from abc import ABC , abstractmethod 
from uuid import UUID
from shared.schemas.document_record import DocumentRecord , DocumentStatus

class DocumentRepository(ABC):
    
    @abstractmethod
    async def register(self , document: DocumentRecord ) -> bool:
        pass
    
    @abstractmethod
    async def get_by_hash(self , content_hash :str) -> DocumentRecord:
        pass
    
    @abstractmethod
    async def transition_status( self , document_id: UUID , expected_status:DocumentStatus , new_status:DocumentStatus ) ->bool:
        pass
    
    @abstractmethod
    async def get_by_id(self  , document_id:UUID ) ->DocumentRecord | None :
        pass
    


