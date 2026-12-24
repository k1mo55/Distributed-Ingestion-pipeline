from .base import VectorDb
from qdrant_client import AsyncQdrantClient
from qdrant_client.models import VectorParams , Distance , PointStruct
from ...schemas.embedded_chunk import EmbeddedChunk


class QdrantClient(VectorDb):
    
    def __init__(self , url: str , collection_name: str , vector_size: int = 384 , api_key: str = None , batch_size: int = 100 ):
        if batch_size > 0 :
            self.batch_size = batch_size
        self.collection_name = collection_name
        self.vector_size = vector_size
        self.client = AsyncQdrantClient( url=url )

    async def connect(self) -> None:
        if not await self.client.collection_exists( collection_name=self.collection_name ):
            await self.client.create_collection(
                collection_name=self.collection_name ,
                vectors_config=VectorParams(
                    size= self.vector_size , 
                    distance= Distance.COSINE
                )
            )
    
    async def upsert(self, chunks: list[EmbeddedChunk] )-> None:
        if not chunks:
            return
        
        for i in range(0 , len(chunks) , self.batch_size):
            points: list[PointStruct] = []
            for embedded_chunk in chunks[i:i+self.batch_size]:
                points.append(
                    PointStruct(
                        id = str(embedded_chunk.chunk.chunk_id) ,
                        vector=embedded_chunk.embedding , 
                        payload={
                            "document_id": str(embedded_chunk.chunk.document_id),
                            "file_name": embedded_chunk.chunk.file_name,
                            "page_numbers": embedded_chunk.chunk.page_numbers,
                            "text": embedded_chunk.chunk.text
                        }
                    )
                )
            await self.client.upsert(
                collection_name=self.collection_name , 
                points=points , 
                wait = True
            )
    
    async def close(self)->None:
        await self.client.close()
        