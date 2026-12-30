import argparse
import asyncio
import os
from uuid import UUID

from dotenv import load_dotenv
from qdrant_client import AsyncQdrantClient, models

from shared.database.session import Database
from shared.messaging.rabbitmq import RabbitMQPublisher
from shared.repositories.postgres import PostgresDocumentRepository
from shared.schemas.document_record import DocumentStatus
from shared.schemas.ingestion_job import IngestionJob


async def main(document_id: UUID) -> None:
    load_dotenv()

    db = Database(os.environ["POSTGRES_URL"])
    publisher = RabbitMQPublisher(
        url=os.environ["RABBITMQ_URL"],
        queue_name="ingestion_jobs",
    )
    qdrant = AsyncQdrantClient(url=os.environ["QDRANT_BASE_URL"])
    repository = PostgresDocumentRepository(db.session_factory)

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
            collection_name="ingestion_chunks",
            count_filter=document_filter,
            exact=True,
        )
        return result.count

    try:
        document = await repository.get_by_id(document_id)

        if document is None:
            raise RuntimeError(f"Document {document_id} not found")

        if document.status != DocumentStatus.COMPLETED:
            raise RuntimeError(
                f"Choose a COMPLETED document; current status: {document.status}"
            )

        before = await count_points()
        if before == 0:
            raise RuntimeError(
                "Choose a completed document with existing indexed vectors."
            )

        print(f"Document ID: {document_id}")
        print(f"Original vector count: {before}")

        # Create one test job and serialize it once, so both messages
        # carry exactly the same job_id and document_id.
        job = IngestionJob(
            document_id=document.document_id,
            file_name=document.file_name,
            bucket_name=document.bucket_name,
            object_key=document.object_key,
        )
        payload = job.model_dump_json().encode("utf-8")

        await publisher.connect()
        for attempt in range(1, 3):
            await publisher.publish(payload)
            print(f"Published duplicate message {attempt}/2: {job.job_id}")

        print("\nCheck the worker terminal for TWO messages with:")
        print(f"  Document ID: {document_id}")
        print("  Embedded chunks: 0")
        print("Check RabbitMQ for successful consumption as well.")
        await asyncio.to_thread(
            input, "Press Enter after both messages have been handled..."
        )

        after = await count_points()
        updated = await repository.get_by_id(document_id)

        print(f"Vector count before: {before}")
        print(f"Vector count after:  {after}")

        if before != after:
            raise AssertionError("Vector count changed after duplicate jobs")

        if updated is None or updated.status != DocumentStatus.COMPLETED:
            raise AssertionError("Document did not remain COMPLETED")

        print("PASS: Vector count and document status unchanged.")
        print("Confirm both worker messages were handled without errors.")

    finally:
        try:
            await publisher.close()
        finally:
            try:
                await qdrant.close()
            finally:
                await db.close()


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("document_id", type=UUID)
    args = parser.parse_args()
    asyncio.run(main(args.document_id))
