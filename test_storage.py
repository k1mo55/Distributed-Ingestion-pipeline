import asyncio
import os
from pathlib import Path
from dotenv import load_dotenv
from shared.storage.s3 import S3Storage

load_dotenv()


async def main():
    storage = S3Storage(
        endpoint_url=os.environ["S3_ENDPOINT_URL"],
        access_key=os.environ["S3_ACCESS_KEY"],
        secret_key=os.environ["S3_SECRET_KEY"]
    )

    bucket = os.environ["S3_BUCKET"]
    object_key = "test/example.pdf"

    source = Path("example.pdf")
    destination = Path("downloaded.pdf")

    try:
        # Test upload
        with source.open("rb") as file:
            await storage.upload(bucket, object_key, file)

        print("Upload successful")

        # Test download
        await storage.download(bucket, object_key, destination)

        print("Download successful")

        # Test delete
        await storage.delete(bucket, object_key)

        print("Delete successful")

    finally:
        await storage.close()
        print("Storage client closed")


if __name__ == "__main__":
    asyncio.run(main())