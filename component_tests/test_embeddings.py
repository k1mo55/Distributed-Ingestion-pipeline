import asyncio
from services.ingestion_worker.clients.embeddings.tei import TeiClient


async def main():
    client = TeiClient(
        base_url="http://localhost:8080"
    )

    try:
        texts = [
            "RabbitMQ is a message broker.",
            "RustFS is an object storage system.",
            "Qdrant is a vector database."
        ]

        embeddings = await client.embed(texts)

        assert len(embeddings) == len(texts)
        assert all(len(vector) == 384 for vector in embeddings)
        assert await client.embed([]) == []

        print(f"Total embeddings: {len(embeddings)}")
        print(f"Dimensions: {len(embeddings[0])}")
        print(f"First 5 values: {embeddings[0][:5]}")
        print("All tests passed!")

    finally:
        await client.close()


if __name__ == "__main__":
    asyncio.run(main())