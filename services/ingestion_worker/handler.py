from shared.schemas.ingestion_job import IngestionJob
from shared.storage.base import ObjectStorage
from .pipeline import IngestionPipeline
class IngestionWorker:
    def __init__(self ,pipeline: IngestionPipeline):
        self.pipeline = pipeline
    
    async def handle_message(self , message: bytes) -> None:
        job = IngestionJob.model_validate_json(message)

        chunks = await self.pipeline.run(
            job=job
        )
        
        print(f"Document ID: {job.document_id}")
        print(f"Generated chunks: {len(chunks)}")
        