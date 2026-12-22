from fastapi import FastAPI, Request , UploadFile , HTTPException
from contextlib import asynccontextmanager
import os
from dotenv import load_dotenv
from shared.messaging.rabbitmq import RabbitMQPublisher
from .schemas import IngestionResponse
from .service import IngestionService
from shared.storage.s3 import S3Storage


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
    
    try:
        await publisher.connect()
        app.state.service = IngestionService(
            publisher=publisher ,
            storage= storage ,
            bucket_name = os.environ["S3_BUCKET"]
        )
        yield
    finally:
        try:
            await publisher.close()
        finally:
            await storage.close()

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
    return IngestionResponse(
        job_id = result.job_id , 
        document_id=result.document_id
    )
    
