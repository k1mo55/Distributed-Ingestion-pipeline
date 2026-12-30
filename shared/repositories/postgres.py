from .base import DocumentRepository
from sqlalchemy.ext.asyncio import async_sessionmaker
from shared.schemas.document_record import DocumentRecord , DocumentStatus
from sqlalchemy.dialects.postgresql import insert
from ..database.models.document import DocumentModel
from sqlalchemy import select , update
from uuid import UUID

class PostgresDocumentRepository(DocumentRepository):
    def __init__(self , session_factory: async_sessionmaker ):
        self.session_factory = session_factory
        
          
    async def register(self, document : DocumentRecord )-> bool :
        async with self.session_factory() as session:
            stmt = (
                insert(DocumentModel)
                .values( **document.model_dump() )
                .on_conflict_do_nothing(
                    index_elements=[DocumentModel.content_hash]
                )
                .returning(DocumentModel.document_id)
            )
            result = await session.execute(stmt)
            
            document_id = result.scalar_one_or_none()
            
            await session.commit()
            return document_id is not None
                
    
    async def get_by_hash(self, content_hash:str)-> DocumentRecord:
        async with self.session_factory() as  session:
            stmt = select(DocumentModel).where(
                DocumentModel.content_hash == content_hash
            )
            result = await session.execute(stmt)
            document = result.scalar_one_or_none()
            
            if document is None:
                return None                
            return DocumentRecord.model_validate(
                document , from_attributes=True
            )

        
    async def transition_status(self, document_id:UUID , expected_status: DocumentStatus, new_status:DocumentStatus):
        
        async with self.session_factory() as  session:
            stmt = (
                update(DocumentModel)
                .where(
                    DocumentModel.status == expected_status.value ,
                    DocumentModel.document_id == document_id ,
                )
                .values(
                    status = new_status.value
                )
                .returning(
                    DocumentModel.document_id
                )
            )
            result = await session.execute(stmt)
            updated_id = result.scalar_one_or_none()
            await session.commit()
            
            return updated_id is not None

    async def get_by_id(self, document_id: UUID ) -> DocumentRecord | None:
        async with self.session_factory() as  session:
            stmt = (
                select(DocumentModel).
                where(
                    DocumentModel.document_id == document_id
                )
            )
            result = await session.execute(stmt)
            document = result.scalar_one_or_none()
            if document is None:
                return None
            return DocumentRecord.model_validate(
                document , from_attributes=True
            )