from abc import ABC, abstractmethod
from typing import BinaryIO
from pathlib import Path


class ObjectStorage(ABC):
    
    
    # streaming : we dont upload the pdf into ram , we appload part then part (BinaryIO)
    
    @abstractmethod
    async def upload(self , bucket: str , object_key:str , file: BinaryIO )-> None:
        pass 
    
    @abstractmethod
    async def download(self , bucket: str , object_key:str , destination: Path ) -> None:
        pass 
    
    @abstractmethod
    async def delete(self , bucket: str , object_key:str ) -> None:
        pass 
        
    @abstractmethod
    async def close(self) -> None:
        pass
            