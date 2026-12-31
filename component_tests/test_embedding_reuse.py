"""Test in-memory embedding reuse without external services.

Run from the project root:
    python test_embedding_reuse.py
"""

import asyncio
from unittest.mock import Mock
from uuid import uuid4

from services.ingestion_worker.pipeline import IngestionPipeline
from services.ingestion_worker.schemas.chunk import Chunk
from services.ingestion_worker.clients.embeddings.base import EmbeddingClient


class MockEmbeddingClient(EmbeddingClient):
    """Return predictable vectors and record every embedding request."""

    def __init__(self):
        self.calls: list[list[str]] = []
        self.vectors = {
            "Apple": [1.0, 0.0, 0.0],
            "Banana": [0.0, 1.0, 0.0],
            "Orange": [0.0, 0.0, 1.0],
        }

    async def embed(self, texts: list[str]) -> list[list[float]]:
        self.calls.append(list(texts))
        return [self.vectors[text].copy() for text in texts]

    async def close(self) -> None:
        pass


def make_chunks(texts: list[str]) -> list[Chunk]:
    document_id = uuid4()

    return [
        Chunk(
            chunk_id=uuid4(),
            document_id=document_id,
            file_name="test.pdf",
            page_numbers=[index + 1],
            text=text,
        )
        for index, text in enumerate(texts)
    ]


async def main() -> None:
    client = MockEmbeddingClient()

    # Other pipeline dependencies are unused by _embed_chunks().
    # Mocks let us test this method without connecting to anything.
    pipeline = IngestionPipeline(
        parser=Mock(),
        chunker=Mock(),
        storage=Mock(),
        embedding_client=client,
        vectordb_client=Mock(),
        document_repository=Mock(),
        batch_size=3,
    )

    chunks = make_chunks([
        "Apple", "Banana", "Apple",
        "Banana", "Orange", "Apple",
    ])

    results = await pipeline._embed_chunks(chunks)

    # Test 1: Duplicates within the first batch and across batches
    # must not be sent to the embedding service again.
    assert client.calls == [["Apple", "Banana"], ["Orange"]], (
        f"Unexpected embedding requests: {client.calls}"
    )
    print("PASS 1: Only three unique texts were embedded across two batches")
    print(f"  First request:  {client.calls[0]}")
    print(f"  Second request: {client.calls[1]}")

    # Test 2: Every original chunk must still have an output.
    assert len(results) == len(chunks) == 6
    print("PASS 2: All six embedded chunks were returned")

    # Test 3: Confirm the correct vector is assigned to each occurrence.
    for chunk, result in zip(chunks, results, strict=True):
        assert result.embedding == client.vectors[chunk.text], (
            f"Incorrect embedding for {chunk.text}"
        )

    assert results[0].embedding == results[2].embedding == results[5].embedding
    assert results[1].embedding == results[3].embedding
    print("PASS 3: Identical texts reuse the correct embeddings")

    # Test 4: IDs, metadata, text and order must remain intact.
    assert [result.chunk.model_dump() for result in results] == [
        chunk.model_dump() for chunk in chunks
    ]
    print("PASS 4: Original chunk IDs, metadata and order preserved")

    # Test 5: A fresh call must recompute embeddings because this cache
    # is local to one ingestion operation, not shared across documents.
    client.calls.clear()
    new_chunks = make_chunks([chunk.text for chunk in chunks])
    new_results = await pipeline._embed_chunks(new_chunks)

    assert client.calls == [["Apple", "Banana"], ["Orange"]]
    assert len(new_results) == 6
    assert [item.chunk.model_dump() for item in new_results] == [
        chunk.model_dump() for chunk in new_chunks
    ]
    print("PASS 5: Cache resets between separate ingestion operations")

    # Test 6: A fully cached batch should not trigger an empty request.
    client.calls.clear()
    repeated = make_chunks(["Apple"] * 6)
    repeated_results = await pipeline._embed_chunks(repeated)

    assert client.calls == [["Apple"]], (
        f"Expected exactly one non-empty request, got {client.calls}"
    )
    assert len(repeated_results) == 6
    assert all(item.embedding == client.vectors["Apple"]
               for item in repeated_results)
    print("PASS 6: Fully cached batches skip the embedding client")

    # Test 7: Empty inputs should not trigger embedding requests.
    client.calls.clear()
    assert await pipeline._embed_chunks([]) == []
    assert client.calls == []
    print("PASS 7: Empty input produces no embedding requests")

    print("\nAll seven in-memory embedding reuse tests passed!")


if __name__ == "__main__":
    asyncio.run(main())
