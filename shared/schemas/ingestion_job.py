from pydantic import BaseModel , Field
from uuid import UUID , uuid4
from datetime import datetime, timezone

class IngestionJob(BaseModel):
    job_id : UUID = Field( default_factory= uuid4 )
    document_id : UUID
    file_name:str
    created_at: datetime = Field(
    default_factory=lambda: datetime.now(timezone.utc) )
    
    bucket_name : str
    object_key: str