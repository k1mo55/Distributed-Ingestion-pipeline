import asyncio
import os

from dotenv import load_dotenv
from sqlalchemy import text
from shared.database.session import Database

load_dotenv()


async def main():
    db = Database(url=os.environ["POSTGRES_URL"])

    try:
        async with db.session_factory() as session:
            result = await session.execute(text("SELECT 1"))
            print(result.scalar_one())
    finally:
        await db.close()


if __name__ == "__main__":
    asyncio.run(main())