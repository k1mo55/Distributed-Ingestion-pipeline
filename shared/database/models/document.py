from datetime import datetime
from uuid import UUID

from sqlalchemy import String ,Text , DateTime , Uuid , func
from sqlalchemy.orm import Mapped , mapped_column
from shared.schemas.document_record import DocumentStatus
from ..base import Base

class DocumentModel(Base):
    __tablename__ = "documents"
    
    document_id : Mapped[UUID] = mapped_column(
        Uuid , primary_key=True 
    ) 
    
    content_hash: Mapped[str] = mapped_column(
        String(64) , unique=True , nullable=False
    )
    
    file_name:Mapped[str] = mapped_column(
        Text  , nullable=False
    )
    
    bucket_name:Mapped[str] = mapped_column(
        Text , nullable=False
    )
    
    object_key:Mapped[str] = mapped_column(
        Text , nullable=False
    )
    
    status: Mapped[bool] = mapped_column(
        String(20) , nullable=False , server_default=DocumentStatus.REGISTERED.value
    )
    
    created_at:Mapped[datetime] = mapped_column(
        DateTime(timezone=True) , server_default= func.now() , nullable= False
    )
    
    