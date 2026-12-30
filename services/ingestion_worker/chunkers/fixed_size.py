from langchain_text_splitters import TokenTextSplitter
from .base import DocumentChunker
from ..schemas.document import ParsedDocument
from ..schemas.chunk import Chunk
from uuid import uuid5

class FixedSizeChunker(DocumentChunker):
    def __init__(self , chunk_size:int = 256 , chunk_overlap:int = 32):
        self.splitter = TokenTextSplitter(
            chunk_size = chunk_size, 
            chunk_overlap = chunk_overlap
        )
        self.config_id = f"fixed:v1:{chunk_size}:{chunk_overlap}"
    
    def chunk(self, document:ParsedDocument) -> list[Chunk]:
        chunks : list[Chunk] = []
        for page in document.pages:
            if not page.text.strip():
                continue
            for chunk_index , text in enumerate( self.splitter.split_text(page.text) ) :
                chunks.append(
                    Chunk(
                        chunk_id=uuid5(
                            document.document_id , 
                            f"{self.config_id}:{page.page_number}:{chunk_index}"
                            ),
                        document_id=document.document_id ,
                        file_name=document.file_name ,
                        page_numbers=[page.page_number] ,
                        text=text
                    )
                )
        return chunks