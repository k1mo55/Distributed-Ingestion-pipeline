from fastapi import FastAPI, Request , UploadFile , HTTPException
from contextlib import asynccontextmanager
import os
from dotenv import load_dotenv
from shared.messaging.rabbitmq import RabbitMQPublisher
from .schemas import IngestionResponse
from .service import IngestionService
from shared.storage.s3 import S3Storage
from shared.repositories.postgres import PostgresDocumentRepository
from shared.database.session import Database 
from shared.schemas.document_record import DocumentRecord

load_dotenv()

@asynccontextmanager
async def lifespan(app: FastAPI):
    publisher = RabbitMQPublisher(
        url=os.environ["RABBITMQ_URL"],
        queue_name="ingestion_jobs"
    )
    storage = S3Storage(
        endpoint_url= os.environ["S3_ENDPOINT_URL"] ,
        access_key=  os.environ["S3_ACCESS_KEY"] ,
        secret_key= os.environ["S3_SECRET_KEY"] ,
    )
    db = Database(url=os.environ["POSTGRES_URL"])
    document_repository = PostgresDocumentRepository(
        session_factory=db.session_factory
    )
    try:
        await publisher.connect()
        app.state.service = IngestionService(
            publisher=publisher ,
            storage= storage ,
            bucket_name = os.environ["S3_BUCKET"] , 
            document_repository= document_repository
        )
        yield
    finally:
        try:
            await publisher.close()
        finally:
            try:
                await storage.close()
            finally:
                await db.close()

app = FastAPI(lifespan=lifespan)

@app.post("/ingest", status_code=202)
async def ingest(pdf:UploadFile , request :Request ) -> IngestionResponse:
    
    if not pdf.filename:
        raise HTTPException(
            status_code= 400 ,
            detail="File name required"
        )
    result = await request.app.state.service.submit_job(
        pdf.filename , 
        pdf.file
    )
    if isinstance(result, DocumentRecord):
        raise HTTPException(
            status_code=409,
            detail={
                "message": "Document already registered",
                "document_id": str(result.document_id),
                "status": result.status.value
            }
        )
    return IngestionResponse(
        job_id = result.job_id , 
        document_id=result.document_id
    )
    
