from shared.schemas.ingestion_job import IngestionJob
from shared.storage.base import ObjectStorage
from tempfile import TemporaryDirectory
from pathlib import Path

class IngestionWorker:
    def __init__(self , storage: ObjectStorage ):
        self.storage = storage
    
    async def handle_message(self , message: bytes) -> None:
        job = IngestionJob.model_validate_json(message)
        with TemporaryDirectory() as temp_dir:
            destination = Path(temp_dir) / "original.pdf"
            await self.storage.download(
                bucket = job.bucket_name ,
                object_key = job.object_key ,
                destination= destination
            )
            print(f"Downloaded: {destination}")
            print(f"File size: {destination.stat().st_size} bytes")
        