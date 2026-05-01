from sqlalchemy.ext.asyncio import create_async_engine, async_sessionmaker, AsyncSession
from _pay_flow.core.config import settings

engine = create_async_engine(settings.db_url, pool_size=10, max_overflow=20)
AsyncSessionLocal = async_sessionmaker(engine, class_=AsyncSession, expire_on_commit=False)


async def get_db_session() -> AsyncSession:
    async with AsyncSessionLocal() as session:
        try:
            yield session
            await session.commit()
        except Exception:
            await session.rollback()
            raise
