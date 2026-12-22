from pydantic import BaseModel , Field
from uuid import UUID , uuid4

    
class IngestionResponse(BaseModel):
    job_id : UUID = Field( default_factory= uuid4 )
    document_id : UUID
    
