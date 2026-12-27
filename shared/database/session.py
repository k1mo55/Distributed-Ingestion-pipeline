from sqlalchemy.ext.asyncio import(
    create_async_engine , 
    async_sessionmaker
)


class Database:
    def __init__(self , url:str ):
        self.engine = create_async_engine(url)
        self.session_factory = async_sessionmaker(
            bind=self.engine , expire_on_commit= False
        )
        
        
    async def close(self):
        await self.engine.dispose()
        
