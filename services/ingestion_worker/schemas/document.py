from pydantic import BaseModel
from uuid import UUID

class DocumentPage(BaseModel):
    page_number : int
    text : str


class ParsedDocument(BaseModel):
    document_id: UUID    
    file_name : str
    pages: list[DocumentPage]

