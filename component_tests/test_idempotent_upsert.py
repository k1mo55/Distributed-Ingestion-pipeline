import argparse
import asyncio
import os
from pathlib import Path
from uuid import UUID, uuid4

from dotenv import load_dotenv
from qdrant_client import AsyncQdrantClient, models

from services.ingestion_worker.chunkers.fixed_size import FixedSizeChunker
from services.ingestion_worker.clients.embeddings.tei import TeiClient
from services.ingestion_worker.clients.vector_db.qdrant import QdrantClient
from services.ingestion_worker.parsers.pypdf import PypdfParser
from services.ingestion_worker.schemas.embedded_chunk import EmbeddedChunk


COLLECTION_NAME = "test_idempotent_chunks"
EMBEDDING_BATCH_SIZE = 32


async def process_pdf(
    pdf_path: Path,
    document_id: UUID,
    parser: PypdfParser,
    chunker: FixedSizeChunker,
    embedding_client: TeiClient,
) -> list[EmbeddedChunk]:
    document = await asyncio.to_thread(
        parser.parse,
        file_path=pdf_path,
        document_id=document_id,
        file_name=pdf_path.name,
    )
    chunks = await asyncio.to_thread(chunker.chunk, document=document)

    if not chunks:
        raise RuntimeError("No chunks generated. Use a PDF with extractable text.")

    if len({chunk.chunk_id for chunk in chunks}) != len(chunks):
        raise AssertionError("Chunk IDs are not unique within the document")

    embedded_chunks = []
    for start in range(0, len(chunks), EMBEDDING_BATCH_SIZE):
        batch = chunks[start:start + EMBEDDING_BATCH_SIZE]
        embeddings = await embedding_client.embed(
            texts=[chunk.text for chunk in batch]
        )
        embedded_chunks.extend(
            EmbeddedChunk(chunk=chunk, embedding=embedding)
            for chunk, embedding in zip(batch, embeddings, strict=True)
        )

    return embedded_chunks


async def main(pdf_path: Path) -> None:
    if not pdf_path.is_file():
        raise FileNotFoundError(pdf_path)

    load_dotenv()
    document_id = uuid4()
    qdrant_url = os.environ["QDRANT_BASE_URL"]
    parser = PypdfParser()
    chunker = FixedSizeChunker()
    embedding_client = TeiClient(os.environ["TEI_BASE_URL"])
    vector_db = QdrantClient(
        url=qdrant_url,
        collection_name=COLLECTION_NAME,
    )
    qdrant = AsyncQdrantClient(url=qdrant_url)

    document_filter = models.Filter(
        must=[
            models.FieldCondition(
                key="document_id",
                match=models.MatchValue(value=str(document_id)),
            )
        ]
    )

    async def count_points() -> int:
        result = await qdrant.count(
            collection_name=COLLECTION_NAME,
            count_filter=document_filter,
            exact=True,
        )
        return result.count

    try:
        await vector_db.connect()
        print(f"Collection: {COLLECTION_NAME}")
        print(f"Test document ID: {document_id}")

        initial_count = await count_points()
        assert initial_count == 0, "Expected no points for a fresh test ID"

        # First ingestion: parse, chunk, embed and upsert.
        first = await process_pdf(
            pdf_path, document_id, parser, chunker, embedding_client
        )
        first_ids = [item.chunk.chunk_id for item in first]

        await vector_db.upsert(chunks=first)
        first_count = await count_points()

        print(f"Chunks generated: {len(first)}")
        print(f"Points after first upsert: {first_count}")

        assert first_count == len(first), "Not all chunks were indexed"

        # Simulate retry by repeating all the work with the same document ID.
        second = await process_pdf(
            pdf_path, document_id, parser, chunker, embedding_client
        )
        second_ids = [item.chunk.chunk_id for item in second]

        assert first_ids == second_ids, "Chunk IDs changed on repeated processing"

        await vector_db.upsert(chunks=second)
        second_count = await count_points()
        print(f"Points after second upsert: {second_count}")

        assert second_count == first_count, "Retry created duplicate vectors"

        # Confirm all expected point IDs still exist.
        stored_points = await qdrant.retrieve(
            collection_name=COLLECTION_NAME,
            ids=[str(chunk_id) for chunk_id in second_ids],
            with_payload=True,
            with_vectors=False,
        )
        assert {str(point.id) for point in stored_points} == {
            str(chunk_id) for chunk_id in second_ids
        }, "Stored point IDs do not match expected chunk IDs"
        assert all(
            (point.payload or {}).get("document_id") == str(document_id)
            for point in stored_points
        ), "Stored document IDs do not match test document"

        print("PASS 1: Chunk IDs are deterministic")
        print("PASS 2: All expected points were indexed")
        print("PASS 3: Repeated upsert did not increase the point count")
        print("\nIdempotent vector upsert test passed!")
        print("Test points remain in the dedicated test collection for inspection.")

    finally:
        try:
            await qdrant.close()
        finally:
            try:
                await vector_db.close()
            finally:
                await embedding_client.close()


if __name__ == "__main__":
    arg_parser = argparse.ArgumentParser(description=__doc__)
    arg_parser.add_argument("pdf_path", type=Path)
    args = arg_parser.parse_args()
    asyncio.run(main(args.pdf_path))
