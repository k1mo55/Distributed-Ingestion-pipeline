from abc import ABC , abstractmethod


class EmbeddingClient(ABC):
    
    @abstractmethod
    async def embed( self , texts: list[str] ) -> list[list[float]]:
        pass
    
    @abstractmethod
    async def close(self) ->None:
        pass
