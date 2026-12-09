import asyncio
import os

from dotenv import load_dotenv
from uuid import uuid4

from shared.messaging.rabbitmq import RabbitMQPublisher
from shared.schemas.ingestion_job import IngestionJob

load_dotenv()


async def main():
    publisher = RabbitMQPublisher(
        url=os.environ["RABBITMQ_URL"],
        queue_name="ingestion_jobs"
    )

    try:
        await publisher.connect()

        job = IngestionJob(
            document_id=uuid4(),
            file_name="example.pdf"
        )

        await publisher.publish(
            job.model_dump_json().encode("utf-8")
        )

        print("Job published successfully")

    finally:
        await publisher.close()


if __name__ == "__main__":
    asyncio.run(main())