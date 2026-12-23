from .base import DocumentParser
from pypdf import PdfReader
from ..schemas.document import ParsedDocument , DocumentPage
from pathlib import Path
from uuid import UUID

class PypdfParser(DocumentParser):
    
    def parse(self, file_path: Path, document_id:UUID, file_name:str)-> ParsedDocument:
        pages : list[DocumentPage] = []
        with file_path.open("rb") as file:
            reader = PdfReader(file)
            for page in reader.pages:
                text = page.extract_text()
                pages.append(
                    DocumentPage(
                        page_number= page.page_number + 1 , 
                        text= text
                    )
                )
        return ParsedDocument(
            document_id = document_id ,
            file_name=file_name ,
            pages=pages
        )
