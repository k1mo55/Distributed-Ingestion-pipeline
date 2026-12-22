from .base import ObjectStorage
import boto3
from typing import BinaryIO
import asyncio
from pathlib import Path


class S3Storage(ObjectStorage):
    def __init__(self , endpoint_url :str , access_key:str , secret_key:str , region_name: str = "us-east-1"):
        self.client = boto3.client(
            service_name="s3",
            endpoint_url=endpoint_url,
            region_name=region_name,
            aws_secret_access_key=secret_key,
            aws_access_key_id=access_key
        )

    async def upload(self, bucket : str , object_key: str, file: BinaryIO) -> None:
        await asyncio.to_thread(
            self.client.upload_fileobj ,
            file , bucket , object_key
        )
        
    async def download(self, bucket: str , object_key: str, destination: Path ) -> None:
        await asyncio.to_thread(
            self.client.download_file , 
            bucket , 
            object_key ,
            str(destination) 
        )
    async def delete(self, bucket: str, object_key: str) -> None:
        await asyncio.to_thread(
            self.client.delete_object,
            Bucket=bucket,
            Key=object_key
        )
        
    async def close(self) -> None:
        await asyncio.to_thread(self.client.close)
        