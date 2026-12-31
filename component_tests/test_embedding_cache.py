"""Integration tests for RedisEmbeddingCache.

Start Redis, then run from the project root:
    python test_embedding_cache.py
"""

import asyncio
import math
import os
from uuid import uuid4

from dotenv import load_dotenv

from services.ingestion_worker.clients.cache.redis import RedisEmbeddingCache


def assert_vector(actual: list[float], expected: list[float]) -> None:
    assert len(actual) == len(expected), "Embedding dimension mismatch"
    assert all(
        math.isclose(a, b, rel_tol=1e-6, abs_tol=1e-7)
        for a, b in zip(actual, expected, strict=True)
    ), f"Expected {expected}, got {actual}"


async def main() -> None:
    load_dotenv()
    url = os.environ["REDIS_URL"]

    # Unique keys ensure no existing application entries are touched.
    prefix = f"test:embedding:{uuid4()}"
    key_a = f"{prefix}:a"
    key_b = f"{prefix}:b"
    missing_key = f"{prefix}:missing"
    expiry_key = f"{prefix}:expiry"

    vector_a = [0.12, -0.35, 0.89]
    vector_b = [0.42, 0.75, -0.21]
    updated_vector = [0.5, 0.6, 0.7]

    cache = RedisEmbeddingCache(url=url, ttl=60)
    second_cache = RedisEmbeddingCache(url=url, ttl=60)
    short_cache = RedisEmbeddingCache(url=url, ttl=2)

    try:
        # 1. Store multiple embeddings in one operation.
        await cache.set_many({
            key_a: vector_a,
            key_b: vector_b,
        })
        results = await cache.get_many([key_a, key_b])
        assert set(results) == {key_a, key_b}, results
        print("PASS 1: Multiple embeddings stored")

        # 2. Check values after float32 serialization/deserialization.
        assert_vector(results[key_a], vector_a)
        assert_vector(results[key_b], vector_b)
        print("PASS 2: Existing embeddings retrieved correctly")

        # 3. Missing keys return no entry.
        assert await cache.get_many([missing_key]) == {}
        print("PASS 3: Missing keys return an empty dictionary")

        # 4. Mixed hits and misses, including the missing key in the middle.
        mixed = await cache.get_many([key_a, missing_key, key_b])
        assert set(mixed) == {key_a, key_b}, mixed
        assert_vector(mixed[key_a], vector_a)
        assert_vector(mixed[key_b], vector_b)
        print("PASS 4: Mixed hits and misses handled correctly")

        # 5. Existing keys can be overwritten.
        await cache.set_many({key_a: updated_vector})
        updated = await cache.get_many([key_a, key_b])
        assert_vector(updated[key_a], updated_vector)
        assert_vector(updated[key_b], vector_b)
        print("PASS 5: Existing key overwritten correctly")

        # 6. Confirm TTL expiration. Check expiry within a bounded interval
        # rather than assuming exact timing on every machine.
        await short_cache.set_many({expiry_key: vector_a})
        initial = await short_cache.get_many([expiry_key])
        assert expiry_key in initial, "Short-lived key was not initially present"
        assert_vector(initial[expiry_key], vector_a)

        for _ in range(20):
            await asyncio.sleep(0.25)
            if await short_cache.get_many([expiry_key]) == {}:
                break
        else:
            raise AssertionError("Key did not expire within five seconds")

        print("PASS 6: TTL expiration works")

        # 7. Empty requests must be handled without raising an exception.
        assert await cache.get_many([]) == {}
        await cache.set_many({})
        print("PASS 7: Empty inputs handled correctly")

        # 8. Separate cache clients read the same Redis entries.
        shared = await second_cache.get_many([key_a, key_b])
        assert set(shared) == {key_a, key_b}, shared
        assert_vector(shared[key_a], updated_vector)
        assert_vector(shared[key_b], vector_b)
        print("PASS 8: Embeddings are shared across independent cache instances")

        print("\nAll eight Redis embedding cache tests passed!")

    finally:
        try:
            await short_cache.close()
        finally:
            try:
                await second_cache.close()
            finally:
                await cache.close()

    # Test keys expire automatically; no database-wide cleanup is needed.


if __name__ == "__main__":
    asyncio.run(main())
