from redis.asyncio import Redis
from .base import EmbeddingCache
import struct

class RedisEmbeddingCache(EmbeddingCache):
    def __init__(self , url : str , ttl: int = 86400 ):
        self.client = Redis.from_url(
            url = url , 
            decode_responses = False
        )
        self.ttl = ttl
        
    async def get_many( self , keys:list[str] ) -> dict[ str , list[float] ]:
        if not keys:
            return {}
        values = await self.client.mget(
            keys = keys
        )
        result: dict[str, list[float]] = {}
        for key , value in zip( keys , values , strict = True):
            if value is not None:
                result[key] = self._deserialize(value)
        return result
        
                
    async def set_many( self, embeddings: dict[str, list[float]] ) -> None:
        if not embeddings:
            return
        
        async with self.client.pipeline(transaction=False) as pipe:

            for key, embedding in embeddings.items():
                data = self._serialize(embedding)
                pipe.set(
                    name=key,
                    value=data,
                    ex=self.ttl
                )

            await pipe.execute()
        
            
    
    async def close(self)-> None:
        await self.client.close()
    
    
    
    def _serialize(self, embedding: list[float]) -> bytes:
        data = struct.pack(
            f"<{len(embedding)}f",
            *embedding
        )
        return data

    def _deserialize(self, data: bytes) -> list[float]:
        embedding = list(
            struct.unpack(f"<{len(data) // 4}f", data)
        )
        return embedding