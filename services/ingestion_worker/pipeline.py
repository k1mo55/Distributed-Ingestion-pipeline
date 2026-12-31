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

import asyncio

class IngestionPipeline:
    
    def __init__(self , parser: DocumentParser , chunker: DocumentChunker , storage : ObjectStorage , 
                embedding_client: EmbeddingClient  , vectordb_client : VectorDb ,document_repository : DocumentRepository ,
                batch_size: int = 32 
                ):
        self.parser = parser
        self.chunker = chunker
        self.storage = storage
        self.embedding_client = embedding_client
        self.batch_size = batch_size
        self.vectordb_client = vectordb_client
        self.document_repository = document_repository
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
        embedding_cache: dict[str, list[float]] = {}
        embedded_chunks: list[EmbeddedChunk] = []

        for i in range(0, len(chunks), self.batch_size):
            batch = chunks[i : i + self.batch_size]

            missing_texts: dict[str, str] = {}
            batch_hashes: list[str] = []

            # 1. Identify missing embeddings
            for chunk in batch:
                content_hash = calculate_text_hash(chunk.text)
                batch_hashes.append(content_hash)

                if content_hash not in embedding_cache:
                    missing_texts[content_hash] = chunk.text

            # 2. Generate embeddings for unique missing texts
            if missing_texts:
                embeddings = await self.embedding_client.embed(
                    texts=list(missing_texts.values())
                )

                for content_hash, embedding in zip(
                    missing_texts.keys(), embeddings, strict=True
                ):
                    embedding_cache[content_hash] = embedding

            # 3. Assign embeddings to original chunks
            for chunk, content_hash in zip(
                batch, batch_hashes, strict=True
            ):
                embedded_chunks.append(
                    EmbeddedChunk(
                        chunk=chunk,
                        embedding=embedding_cache[content_hash]
                    )
                )

        return embedded_chunks