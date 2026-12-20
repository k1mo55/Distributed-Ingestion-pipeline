from fastapi import FastAPI, Request
from contextlib import asynccontextmanager
import os
from dotenv import load_dotenv
from shared.messaging.rabbitmq import RabbitMQPublisher
from .schemas import IngestionRequest , IngestionResponse
from .service import IngestionService
load_dotenv()

@asynccontextmanager
async def lifespan(app: FastAPI):
    publisher = RabbitMQPublisher(
        url=os.environ["RABBITMQ_URL"],
        queue_name="ingestion_jobs"
    )
    try:
        await publisher.connect()
        app.state.service = IngestionService(
            publisher=publisher
        )
        yield
    finally:
        await publisher.close()
    

app = FastAPI(lifespan=lifespan)

@app.post("/ingest", status_code=202)
async def ingest(pdf:IngestionRequest , request :Request ) -> IngestionResponse:
    result = await request.app.state.service.submit_job(
        pdf.file_name
    )
    return IngestionResponse(
        job_id = result.job_id , 
        document_id=result.document_id
    )
    
