from abc import ABC , abstractmethod
from collections.abc import Callable , Awaitable

MessageHandler = Callable[[bytes] , Awaitable[None]]

class MessagePublisher(ABC):

    @abstractmethod
    async def connect(self)-> None:
        pass
    
    @abstractmethod
    async def publish(self , message: bytes ) -> None :
        pass
    
    @abstractmethod
    async def close(self)->None:
        pass


class MessageConsumer(ABC):
    
    @abstractmethod
    async def connect(self)-> None:
        pass
    
    @abstractmethod
    async def cosnume(self , handler: MessageHandler ) -> None :
        pass
    
    @abstractmethod
    async def close(self)->None:
        pass