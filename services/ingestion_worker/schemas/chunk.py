from pydantic import BaseModel
from uuid import UUID



class Chunk(BaseModel): 
    chunk_id: UUID
    document_id : UUID
    file_name : str
    page_numbers:list[int]
    text: str
    