import asyncio
from uuid import uuid4

from services.ingestion_worker.clients.vector_db.qdrant import QdrantClient
from services.ingestion_worker.schemas.chunk import Chunk
from services.ingestion_worker.schemas.embedded_chunk import EmbeddedChunk


async def main():
    db = QdrantClient(
        url="http://localhost:6333",
        collection_name="test_documents",
        vector_size=384
    )

    try:
        await db.connect()

        chunk = Chunk(
            chunk_id=str(uuid4()),
            document_id=uuid4(),
            file_name="test.pdf",
            page_numbers=[1],
            text="This is a test chunk."
        )

        embedded_chunk = EmbeddedChunk(
            chunk=chunk,
            embedding=[1.0] + [0.0] * 383
        )

        await db.upsert([embedded_chunk])

        print("Chunk indexed successfully.")
        print(f"Chunk ID: {chunk.chunk_id}")

    finally:
        await db.close()


if __name__ == "__main__":
    asyncio.run(main())