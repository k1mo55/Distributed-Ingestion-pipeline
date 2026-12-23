from abc import ABC , abstractmethod
from uuid import UUID
from pathlib import Path
from ..schemas.document import ParsedDocument
class DocumentParser(ABC):
    
    @abstractmethod
    def parse(self , file_path:Path , document_id: UUID , file_name: str )-> ParsedDocument:
        pass
    

