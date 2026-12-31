from abc import ABC , abstractmethod


class EmbeddingCache(ABC):
    
    @abstractmethod
    async def get_many( self , keys:list[str] ) -> dict[ str , list[float] ]:
        pass
    
    @abstractmethod
    async def set_many( self , embeddings : dict[ str , list[float] ] )-> None:
        pass
    
    @abstractmethod
    async def close(self)-> None:
        pass