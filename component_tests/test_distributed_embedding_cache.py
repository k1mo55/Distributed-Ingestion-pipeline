"""Integration test for local + distributed embedding reuse.

Start Redis and run from the project root:
    python test_distributed_embedding_cache.py

Only Redis is required; TEI and other services are mocked.
Each run uses unique cache namespaces and short-lived test keys.
"""

import asyncio
import math
import os
from unittest.mock import Mock
from uuid import uuid4

from dotenv import load_dotenv

from services.ingestion_worker.clients.cache.redis import RedisEmbeddingCache
from services.ingestion_worker.clients.embeddings.base import EmbeddingClient
from services.ingestion_worker.pipeline import IngestionPipeline
from services.ingestion_worker.schemas.chunk import Chunk


class CountingEmbeddingClient(EmbeddingClient):
    def __init__(self, offset: int = 0):
        self.calls: list[list[str]] = []
        self.offset = offset

    def expected(self, text: str) -> list[float]:
        index = {"Apple": 0, "Banana": 1, "Orange": 2, "Pear": 3}[text]
        vector = [0.0] * 384
        vector[index + self.offset] = 0.8
        vector[index + self.offset + 16] = 0.6
        return vector

    async def embed(self, texts: list[str]) -> list[list[float]]:
        self.calls.append(list(texts))
        return [self.expected(text) for text in texts]

    async def close(self) -> None:
        pass


class CountingRedisCache(RedisEmbeddingCache):
    """Record requests while still using the real Redis server."""

    def __init__(self, url: str):
        super().__init__(url=url, ttl=120)
        self.reads: list[list[str]] = []
        self.writes: list[list[str]] = []

    async def get_many(self, keys: list[str]) -> dict[str, list[float]]:
        self.reads.append(list(keys))
        return await super().get_many(keys=keys)

    async def set_many(self, embeddings: dict[str, list[float]]) -> None:
        self.writes.append(list(embeddings))
        await super().set_many(embeddings=embeddings)


def make_chunks(texts: list[str], filename: str) -> list[Chunk]:
    document_id = uuid4()
    return [
        Chunk(
            chunk_id=uuid4(),
            document_id=document_id,
            file_name=filename,
            page_numbers=[index + 1],
            text=text,
        )
        for index, text in enumerate(texts)
    ]


def make_pipeline(client, cache, config_id):
    return IngestionPipeline(
        parser=Mock(),
        chunker=Mock(),
        storage=Mock(),
        embedding_client=client,
        vectordb_client=Mock(),
        document_repository=Mock(),
        embedding_config_id=config_id,
        embedding_cache=cache,
        batch_size=3,
    )


def verify_results(chunks, results, client):
    assert len(results) == len(chunks), "Chunk occurrences were lost"
    for chunk, result in zip(chunks, results, strict=True):
        assert result.chunk.model_dump() == chunk.model_dump(), (
            "Original chunk identity, metadata or order changed"
        )
        expected = client.expected(chunk.text)
        assert len(result.embedding) == len(expected), "Wrong vector dimension"
        assert all(
            math.isclose(a, b, rel_tol=1e-6, abs_tol=1e-7)
            for a, b in zip(result.embedding, expected, strict=True)
        ), f"Incorrect embedding for {chunk.text}"


async def main():
    load_dotenv()
    url = os.environ["REDIS_URL"]

    # Unique namespaces avoid pre-existing cache hits and never touch
    # the application's normal embedding keys.
    run_id = uuid4().hex
    config_a = f"test:{run_id}:model-v1"
    config_b = f"test:{run_id}:model-v2"

    cache_a = CountingRedisCache(url)
    cache_b = CountingRedisCache(url)
    client_a = CountingEmbeddingClient()
    client_b = CountingEmbeddingClient()
    client_d = CountingEmbeddingClient(offset=4)

    try:
        worker_a = make_pipeline(client_a, cache_a, config_a)
        worker_b = make_pipeline(client_b, cache_b, config_a)

        # A: First ingestion, with duplicates both within and across
        # batches. The second batch is entirely cached locally.
        chunks_a = make_chunks(
            ["Apple", "Banana", "Orange", "Orange", "Apple", "Banana"],
            "document_a.pdf",
        )
        results_a = await worker_a._embed_chunks(chunks_a)
        verify_results(chunks_a, results_a, client_a)

        assert client_a.calls == [["Apple", "Banana", "Orange"]], client_a.calls
        assert len(cache_a.reads) == 1 and len(cache_a.reads[0]) == 3
        assert len(set(cache_a.reads[0])) == 3
        assert len(cache_a.writes) == 1
        assert set(cache_a.writes[0]) == set(cache_a.reads[0])
        stored_keys = set(cache_a.writes[0])
        print("PASS 1: Cold cache generated three unique embeddings")
        print("PASS 2: Local cache avoided additional Redis lookups")

        # B: A different document, a different pipeline and Redis client,
        # but the same embedding configuration.
        chunks_b = make_chunks(
            ["Orange", "Apple", "Banana", "Apple", "Orange", "Banana"],
            "document_b.pdf",
        )
        results_b = await worker_b._embed_chunks(chunks_b)
        verify_results(chunks_b, results_b, client_b)

        assert client_b.calls == [], client_b.calls
        assert len(cache_b.reads) == 1
        assert set(cache_b.reads[0]) == stored_keys
        assert cache_b.writes == [], cache_b.writes
        print("PASS 3: Independent worker reused all embeddings from Redis")

        # C: A mix of existing and new text.
        cache_b.reads.clear()
        cache_b.writes.clear()
        client_b.calls.clear()
        chunks_c = make_chunks(["Apple", "Pear", "Banana"], "document_c.pdf")
        results_c = await worker_b._embed_chunks(chunks_c)
        verify_results(chunks_c, results_c, client_b)

        assert client_b.calls == [["Pear"]], client_b.calls
        assert len(cache_b.reads) == 1 and len(cache_b.reads[0]) == 3
        assert len(cache_b.writes) == 1 and len(cache_b.writes[0]) == 1
        assert set(cache_b.writes[0]).isdisjoint(stored_keys)
        assert set(cache_b.writes[0]) == set(cache_b.reads[0]) - stored_keys
        stored_keys.update(cache_b.writes[0])
        print("PASS 4: Partial Redis hit generated only the missing embedding")

        # D: Same text, incompatible model configuration and vectors.
        cache_b.reads.clear()
        cache_b.writes.clear()
        worker_d = make_pipeline(client_d, cache_b, config_b)
        chunks_d = make_chunks(["Apple", "Banana", "Orange"], "document_d.pdf")
        results_d = await worker_d._embed_chunks(chunks_d)
        verify_results(chunks_d, results_d, client_d)

        assert client_d.calls == [["Apple", "Banana", "Orange"]], client_d.calls
        assert len(cache_b.reads) == 1 and len(cache_b.reads[0]) == 3
        assert len(cache_b.writes) == 1 and len(cache_b.writes[0]) == 3
        assert set(cache_b.writes[0]).isdisjoint(stored_keys)
        print("PASS 5: Different model configuration generated fresh embeddings")
        print("PASS 6: Original chunk IDs, metadata, ordering and vectors preserved")

        print()
        print("Embedding computations:")
        print("  Document A: 3")
        print("  Document B: 0")
        print("  Document C: 1")
        print("  Document D: 3")
        print()
        print("All distributed embedding cache tests passed!")

    finally:
        try:
            await cache_b.close()
        finally:
            await cache_a.close()


if __name__ == "__main__":
    asyncio.run(main())
