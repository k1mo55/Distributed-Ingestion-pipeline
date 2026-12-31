import os
from dotenv import load_dotenv
from shared.messaging.rabbitmq import RabbitMQConsumer
import asyncio
from shared.storage.s3 import S3Storage
from .handler import IngestionWorker
from .pipeline import IngestionPipeline
from .chunkers.fixed_size import FixedSizeChunker
from .parsers.pypdf import PypdfParser
from .clients.embeddings.tei import TeiClient
from .clients.vector_db.qdrant import QdrantClient
from shared.repositories.postgres import PostgresDocumentRepository
from shared.database.session import Database
from .clients.cache.redis import RedisEmbeddingCache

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
    tei_client = TeiClient(
        os.environ["TEI_BASE_URL"]
    )
    vectordb_client = QdrantClient(
        os.environ["QDRANT_BASE_URL"] , 
        collection_name = "ingestion_chunks"
    )
    db = Database(
        os.environ["POSTGRES_URL"]
    )
    document_repo = PostgresDocumentRepository(
        session_factory = db.session_factory
    )
    embedding_cache = RedisEmbeddingCache(
        url= os.environ["REDIS_URL"]
    )
    pipeline = IngestionPipeline(
        parser=parser , 
        chunker=chunker ,
        storage=storage ,
        embedding_client= tei_client , 
        vectordb_client=vectordb_client , 
        document_repository = document_repo,
        embedding_config_id = os.environ["EMBEDDING_CONFIG_ID"] , 
        embedding_cache = embedding_cache
    )
    ingestionWorker  = IngestionWorker(
        pipeline=pipeline
    )
    try:
        await vectordb_client.connect()
        await consumer.connect()
        print("Waiting for ingestion jobs...")
        await consumer.consume(ingestionWorker.handle_message)

    finally:
        try:
            await consumer.close()
        finally:
            try:
                await vectordb_client.close()
            finally:
                try:
                    await tei_client.close()
                finally:
                    try:
                        await storage.close()
                    finally:
                        await db.close()

if __name__ == "__main__":
    asyncio.run(main())


