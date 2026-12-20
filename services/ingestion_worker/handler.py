from shared.schemas.ingestion_job import IngestionJob


async def handle_message(message: bytes) -> None:
    job = IngestionJob.model_validate_json(message)

    print("Received job:", job)