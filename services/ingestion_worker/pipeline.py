from pathlib import Path
from .parsers.base import DocumentParser
from .chunkers.base import DocumentChunker
from shared.storage.base import ObjectStorage
from shared.schemas.ingestion_job import IngestionJob
from tempfile import TemporaryDirectory
from .schemas.chunk import Chunk
import asyncio

class IngestionPipeline:
    
    def __init__(self , parser: DocumentParser , chunker: DocumentChunker , storage : ObjectStorage ):
        self.parser = parser
        self.chunker = chunker
        self.storage = storage
        
    async def run( self , job: IngestionJob ) ->list[Chunk] :
        with TemporaryDirectory() as temp_dir:
            destination = Path(temp_dir) / "original.pdf"
            await self.storage.download(
                bucket=job.bucket_name , 
                object_key=job.object_key , 
                destination=destination
            )
            document = await asyncio.to_thread(
                self.parser.parse ,
                file_path= destination,
                document_id= job.document_id ,
                file_name= job.file_name
                ) 
            chunks:list[Chunk] = await asyncio.to_thread(
                self.chunker.chunk,
                document=document
            )
            return chunks
        