import asyncio
import os
import hashlib

from uuid import uuid4
from dotenv import load_dotenv


from shared.database.session import Database
from shared.repositories.postgres import PostgresDocumentRepository
from shared.schemas.document_record import DocumentRecord , DocumentStatus

load_dotenv()


def create_document(content_hash: str) -> DocumentRecord:
    document_id = uuid4()

    return DocumentRecord(
        document_id=document_id,
        content_hash=content_hash,
        file_name="corpus.pdf",
        bucket_name="documents",
        object_key=str(document_id)
    )


async def main():
    db = Database(url=os.environ["POSTGRES_URL"])

    repository = PostgresDocumentRepository(
        session_factory=db.session_factory
    )

    try:
        content_hash = hashlib.sha256(uuid4().bytes).hexdigest()

        # Test 1: Normal registration
        document = create_document(content_hash)

        result = await repository.register(document)
        assert result is True

        print("Test 1: Registration successful")

        # Test 2: Duplicate registration
        duplicate = create_document(content_hash)

        result = await repository.register(duplicate)
        assert result is False

        print("Test 2: Duplicate prevented")

        # Test 3: Retrieve existing document
        existing = await repository.get_by_hash(content_hash)

        assert existing is not None
        assert existing.document_id == document.document_id
        assert existing.status == DocumentStatus.REGISTERED

        print("Test 3: Retrieval successful")

        # Test 4: Concurrent registration
        new_hash = hashlib.sha256(uuid4().bytes).hexdigest()

        documents = [
            create_document(new_hash)
            for _ in range(10)
        ]

        results = await asyncio.gather(
            *(repository.register(doc) for doc in documents)
        )

        assert results.count(True) == 1
        assert results.count(False) == 9

        print("Test 4: Concurrent registration passed")

        # Test 5: Normal status transition
        result = await repository.transition_status(
            document_id=document.document_id,
            expected_status=DocumentStatus.REGISTERED,
            new_status=DocumentStatus.STORED
        )

        assert result is True

        existing = await repository.get_by_hash(content_hash)

        assert existing is not None
        assert existing.status == DocumentStatus.STORED

        print("Test 5: Status transition successful")

        # Test 6: Incorrect expected status
        result = await repository.transition_status(
            document_id=document.document_id,
            expected_status=DocumentStatus.REGISTERED,
            new_status=DocumentStatus.PROCESSING
        )

        assert result is False

        print("Test 6: Incorrect expected status prevented")

        # Test 7: Concurrent status transitions
        results = await asyncio.gather(
            *(
                repository.transition_status(
                    document_id=document.document_id,
                    expected_status=DocumentStatus.STORED,
                    new_status=DocumentStatus.PROCESSING
                )
                for _ in range(10)
            )
        )

        assert results.count(True) == 1
        assert results.count(False) == 9

        print("Test 7: Concurrent status transitions passed")

        # Test 8: Verify final persisted status
        existing = await repository.get_by_hash(content_hash)

        assert existing is not None
        assert existing.status == DocumentStatus.PROCESSING

        print("Test 8: Final status verified")

        print("\nAll tests passed successfully")

    finally:
        await db.close()


if __name__ == "__main__":
    asyncio.run(main())