from shared.messaging.base import MessagePublisher
from shared.schemas.ingestion_job import IngestionJob
from uuid import uuid4
from shared.storage.base import ObjectStorage
from typing import BinaryIO
import asyncio
from shared.repositories.base import DocumentRepository
from shared.schemas.document_record import DocumentRecord , DocumentStatus
from shared.utils.hashing import compute_file_hash

class IngestionService:
    
    def __init__(self , publisher: MessagePublisher , storage : ObjectStorage , bucket_name : str , document_repository: DocumentRepository):
        self.publisher = publisher
        self.storage = storage
        self.bucket_name = bucket_name
        self.document_repository = document_repository
        
    async def submit_job( self , file_name: str , file : BinaryIO ,  ) -> IngestionJob | DocumentRecord:
        
        content_hash = await asyncio.to_thread(
            compute_file_hash , 
            file=file
        )
        
        document_id = uuid4()
        object_key = f"{document_id}/original.pdf"
        
        document = DocumentRecord(
            document_id=document_id,
            content_hash=content_hash,
            file_name=file_name,
            bucket_name=self.bucket_name,
            object_key=object_key
        )
        registered = await self.document_repository.register(
            document=document
        )
        if not registered:
            existing = await self.document_repository.get_by_hash(
                content_hash=content_hash
            )
            if existing is None:
                raise RuntimeError("Registered document not found")
            return existing
        
        await self.storage.upload(
            bucket= self.bucket_name ,
            object_key = object_key , 
            file=file
        )
        transitioned = await self.document_repository.transition_status(
            document_id=document_id , 
            expected_status=DocumentStatus.REGISTERED ,
            new_status=DocumentStatus.STORED 
        )
        
        if not transitioned:
            raise RuntimeError("Document status transition failed")
        
        job = IngestionJob(
            document_id= document_id,
            file_name=file_name, 
            bucket_name= self.bucket_name ,
            object_key= object_key
            )
        
        
        await self.publisher.publish(
            job.model_dump_json().encode("utf-8")
        )
        return job
        