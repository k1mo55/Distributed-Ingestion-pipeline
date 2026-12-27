from datetime import datetime, timezone
from uuid import UUID
from pydantic import BaseModel, Field
from enum import StrEnum

# REGISTERED	= Registration already exists; check for incomplete upload
# STORED	 = Check job delivery or processing state
# PROCESSING =	Do not initiate another ingestion
# COMPLETED	 = Return the existing document
# FAILED = 	Allow a controlled retry



class DocumentStatus(StrEnum):
    REGISTERED = "registered"
    STORED = "stored"
    PROCESSING = "processing"
    COMPLETED = "completed"
    FAILED = "failed"
    


class DocumentRecord(BaseModel):
    document_id: UUID
    content_hash: str = Field(
        min_length=64,
        max_length=64
    )
    file_name: str
    bucket_name: str
    object_key: str
    created_at: datetime = Field(
        default_factory=lambda: datetime.now(timezone.utc)
    )
    
    status:DocumentStatus = DocumentStatus.REGISTERED