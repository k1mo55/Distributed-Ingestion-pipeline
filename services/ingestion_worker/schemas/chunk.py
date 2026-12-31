from pydantic import BaseModel
from uuid import UUID
from shared.utils.hashing import calculate_text_hash


class Chunk(BaseModel): 
    chunk_id: UUID
    document_id : UUID
    file_name : str
    page_numbers:list[int]
    text: str
    
    @property
    def content_hash(self) -> str:
        return calculate_text_hash(self.text)