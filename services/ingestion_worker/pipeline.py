from pathlib import Path
from .parsers.base import DocumentParser
from .chunkers.base import DocumentChunker
from shared.storage.base import ObjectStorage
from shared.schemas.ingestion_job import IngestionJob
from tempfile import TemporaryDirectory
from .schemas.chunk import Chunk
from .schemas.embedded_chunk import EmbeddedChunk
from .clients.embeddings.base import EmbeddingClient
from .clients.vector_db.base import VectorDb
import asyncio

class IngestionPipeline:
    
    def __init__(self , parser: DocumentParser , chunker: DocumentChunker , storage : ObjectStorage , 
                embedding_client: EmbeddingClient  , vectordb_client : VectorDb ,batch_size: int = 32
                ):
        self.parser = parser
        self.chunker = chunker
        self.storage = storage
        self.embedding_client = embedding_client
        self.batch_size = batch_size
        self.vectordb_client = vectordb_client
        if batch_size <= 0:
            raise ValueError("Batch size must be greater than zero")
        
    
    async def run( self , job: IngestionJob ) -> list[EmbeddedChunk] :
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
        embedded_chunk = await self._embed_chunks(
                chunks=chunks
        )
        await self.vectordb_client.upsert(
            chunks= embedded_chunk
        )
        return embedded_chunk
        
    
    async def _embed_chunks( self, chunks: list[Chunk] ) -> list[EmbeddedChunk]:
            embedded_chunk : list[EmbeddedChunk] = []
            for i in range(0 , len(chunks) , self.batch_size):
                batch = chunks[i:i + self.batch_size]
                texts = [chunk.text for chunk in batch]
                embeddings = await self.embedding_client.embed(
                    texts = texts
                )
                for chunk , embedding in zip( batch , embeddings , strict = True):
                    embedded_chunk.append(
                        EmbeddedChunk(
                            chunk=chunk ,
                            embedding=embedding
                        )
                    )
            
            return embedded_chunk