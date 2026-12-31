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
from shared.repositories.base import DocumentRepository
from shared.schemas.document_record import DocumentStatus , DocumentRecord
from shared.utils.hashing import calculate_text_hash
from .clients.cache.base import EmbeddingCache
import asyncio

class IngestionPipeline:
    
    def __init__(self , parser: DocumentParser , chunker: DocumentChunker , storage : ObjectStorage , 
                embedding_client: EmbeddingClient  , vectordb_client : VectorDb ,document_repository : DocumentRepository ,
                embedding_config_id: str ,embedding_cache : EmbeddingCache ,batch_size: int = 32 
                ):
        self.parser = parser
        self.chunker = chunker
        self.storage = storage
        self.embedding_client = embedding_client
        self.batch_size = batch_size
        self.vectordb_client = vectordb_client
        self.document_repository = document_repository
        self.embedding_config_id = embedding_config_id
        self.embedding_cache = embedding_cache
        if batch_size <= 0:
            raise ValueError("Batch size must be greater than zero")
        
        
    async def run( self , job: IngestionJob ) -> list[EmbeddedChunk] :
        transition = await self.document_repository.transition_status(
            document_id = job.document_id , 
            expected_status = DocumentStatus.STORED , 
            new_status = DocumentStatus.PROCESSING
        )
        
        if not transition:
            record = await self.document_repository.get_by_id(
                document_id=job.document_id
            )
            if record is None:
                raise RuntimeError(
                    f"Document {job.document_id} not found"
                )

            if record.status == DocumentStatus.COMPLETED:
                return []

            if record.status == DocumentStatus.PROCESSING:
                raise RuntimeError(
                    f"Document {job.document_id} is already claimed"
                )

            raise RuntimeError(
                f"Cannot claim document {job.document_id} "
                f"with status {record.status}"
            )
        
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
        transition = await self.document_repository.transition_status(
            document_id = job.document_id , 
            expected_status = DocumentStatus.PROCESSING , 
            new_status = DocumentStatus.COMPLETED
        )
        if not transition:
            raise RuntimeError(
                f"Failed to mark document {job.document_id} as completed"
            )
        return embedded_chunk
        
    
    async def _embed_chunks( self, chunks: list[Chunk] ) -> list[EmbeddedChunk]:
        local_cache: dict[str, list[float]] = {}
        embedded_chunks: list[EmbeddedChunk] = []
        
        for i in range(0, len(chunks), self.batch_size):
            batch = chunks[i:i + self.batch_size]
            
            batch_keys: list[str] = []
            missing_texts: dict[str, str] = {}
            for chunk in batch:
                content_hash = calculate_text_hash(chunk.text)
                key = self._build_cache_key(content_hash)

                batch_keys.append(key)
                if key not in local_cache:
                    missing_texts[key] = chunk.text

            if missing_texts:
                cached_embeddings = await self.embedding_cache.get_many(
                    keys=list(missing_texts.keys())
                )

                local_cache.update(cached_embeddings)
                
                for key in cached_embeddings:
                    missing_texts.pop(key, None)

            if missing_texts:
                embeddings = await self.embedding_client.embed(
                    texts=list(missing_texts.values())
                )
                new_embeddings = dict(
                    zip(
                        missing_texts.keys(),
                        embeddings,
                        strict=True
                    )
                )
                local_cache.update(new_embeddings)
                
                await self.embedding_cache.set_many(
                    embeddings=new_embeddings
                )

            for chunk, key in zip(batch, batch_keys, strict=True):

                embedded_chunks.append(
                    EmbeddedChunk(
                        chunk=chunk,
                        embedding=local_cache[key]
                    )
                )

        return embedded_chunks
    
    def _build_cache_key(self, content_hash: str) -> str:
        return f"embedding:{self.embedding_config_id}:{content_hash}"