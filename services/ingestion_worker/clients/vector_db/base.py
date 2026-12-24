from abc import ABC , abstractmethod
from ...schemas.embedded_chunk import EmbeddedChunk

class VectorDb(ABC):
    
    @abstractmethod
    async def connect(self)->None:
        pass
    
    @abstractmethod
    async def upsert( self , chunks: list[EmbeddedChunk] ) -> None:
        pass
    
    @abstractmethod
    async def close(self) -> None:
        pass