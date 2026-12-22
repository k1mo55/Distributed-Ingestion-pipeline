from shared.messaging.base import MessagePublisher
from shared.schemas.ingestion_job import IngestionJob
from uuid import uuid4
from shared.storage.base import ObjectStorage
from typing import BinaryIO
class IngestionService:
    
    def __init__(self , publisher: MessagePublisher , storage : ObjectStorage , bucket_name : str):
        self.publisher = publisher
        self.storage = storage
        self.bucket_name = bucket_name
        
    async def submit_job( self , file_name: str , file : BinaryIO ,  ) -> IngestionJob:
        document_id = uuid4()
        object_key = f"{document_id}/original.pdf"
        
        job = IngestionJob(
            document_id= document_id,
            file_name=file_name, 
            bucket_name= self.bucket_name ,
            object_key= object_key
            )
        
        await self.storage.upload(
            bucket= self.bucket_name ,
            object_key = object_key , 
            file=file
        )
        
        await self.publisher.publish(
            job.model_dump_json().encode("utf-8")
        )
        return job
        