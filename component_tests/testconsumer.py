import asyncio
import os

from dotenv import load_dotenv
from shared.messaging.rabbitmq import RabbitMQConsumer
from shared.schemas.ingestion_job import IngestionJob

load_dotenv()


async def handle_message(message: bytes) -> None:
    job = IngestionJob.model_validate_json(message)

    print("Received job:", job)


async def main():
    consumer = RabbitMQConsumer(
        url=os.environ["RABBITMQ_URL"],
        queue_name="ingestion_jobs"
    )

    try:
        await consumer.connect()
        print("Waiting for ingestion jobs...")
        await consumer.consume(handle_message)

    finally:
        await consumer.close()


if __name__ == "__main__":
    asyncio.run(main())