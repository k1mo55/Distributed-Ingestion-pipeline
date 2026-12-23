from abc import ABC , abstractmethod
from ..schemas.document import ParsedDocument
from ..schemas.chunk import Chunk
class DocumentChunker(ABC):
    
    @abstractmethod
    def chunk(self , document: ParsedDocument  ) -> list[Chunk]:
        pass
    
