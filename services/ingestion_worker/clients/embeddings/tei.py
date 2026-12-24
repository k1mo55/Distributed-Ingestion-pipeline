from .base import EmbeddingClient
import httpx

class TeiClient(EmbeddingClient):
    
    def __init__(self ,base_url:str , timeout: float = 30.0):
        self.client = httpx.AsyncClient(
            base_url=base_url , 
            timeout= timeout
        )
    async def embed(self, texts: list[str]) -> list[list[float]]:
        if not texts:
            return []
        response = await self.client.post(
            '/embed',
            json = {
                "inputs": texts ,
                "normalize": True ,
                "truncate": True
            }
        )
        response.raise_for_status()
        embeddings = response.json()
        if len(embeddings) != len(texts):
            raise ValueError("Embedding count does not match input count")
        return embeddings

    async def close(self)-> None:
        await self.client.aclose()