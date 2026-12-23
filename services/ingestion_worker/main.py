import os
from dotenv import load_dotenv
from shared.messaging.rabbitmq import RabbitMQConsumer
import asyncio
from shared.storage.s3 import S3Storage
from .handler import IngestionWorker
from .pipeline import IngestionPipeline
from .chunkers.fixed_size import FixedSizeChunker
from .parsers.pypdf import PypdfParser
load_dotenv()

async def main():
    consumer = RabbitMQConsumer(
        url=os.environ["RABBITMQ_URL"],
        queue_name="ingestion_jobs"
    )
    storage = S3Storage(
        endpoint_url= os.environ["S3_ENDPOINT_URL"] ,
        access_key=  os.environ["S3_ACCESS_KEY"] ,
        secret_key= os.environ["S3_SECRET_KEY"] ,
    )
    parser = PypdfParser()
    chunker = FixedSizeChunker()
    pipeline = IngestionPipeline(
        parser=parser , 
        chunker=chunker ,
        storage=storage
    )
    ingestionWorker  = IngestionWorker(
        pipeline=pipeline
    )
    try:
        await consumer.connect()
        print("Waiting for ingestion jobs...")
        await consumer.consume(ingestionWorker.handle_message)

    finally:
        try:
            await consumer.close()
        finally:
            await storage.close()


if __name__ == "__main__":
    asyncio.run(main())


