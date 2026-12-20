from fastapi import FastAPI, Request
from .handler import handle_message
import os
from dotenv import load_dotenv
from shared.messaging.rabbitmq import RabbitMQConsumer
import asyncio

load_dotenv()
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


