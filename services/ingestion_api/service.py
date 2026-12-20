from shared.messaging.base import MessagePublisher
from shared.schemas.ingestion_job import IngestionJob
from uuid import uuid4

class IngestionService:
    
    def __init__(self , publisher: MessagePublisher ):
        self.publisher = publisher
        
    async def submit_job( self , file_name: str ) -> IngestionJob:
        job = IngestionJob(
            document_id=uuid4(),
            file_name=file_name
            )
        await self.publisher.publish(
            job.model_dump_json().encode("utf-8")
        )
        return job
        