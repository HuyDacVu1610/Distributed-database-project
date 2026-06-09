"""SQLAlchemy database engine and session management.

Provides async database connections for FastAPI sites
and synchronous connections for scripts (data seeding, benchmarks).

Theory Reference: Each site has its own database instance,
reflecting the distributed database architecture described in
Özsu & Valduriez, Ch. 1 — "A distributed database is a collection
of multiple, logically interrelated databases distributed over
a computer network."
"""

import logging
from collections.abc import AsyncGenerator

from sqlalchemy import create_engine, text
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker, create_async_engine
from sqlalchemy.orm import Session, sessionmaker

from src.common.config import get_db_settings

logger = logging.getLogger(__name__)


def get_async_engine():
    """Create an async SQLAlchemy engine for the current site's database."""
    settings = get_db_settings()
    return create_async_engine(
        settings.url,
        echo=False,
        pool_size=10,
        max_overflow=20,
        pool_recycle=3600,
        pool_pre_ping=True,
    )


def get_sync_engine():
    """Create a synchronous SQLAlchemy engine (for scripts and data seeding)."""
    settings = get_db_settings()
    return create_engine(
        settings.sync_url,
        echo=False,
        pool_size=5,
        max_overflow=10,
        pool_recycle=3600,
        pool_pre_ping=True,
    )


# Lazy-initialized engines
_async_engine = None
_sync_engine = None


def get_or_create_async_engine():
    """Get or create the async engine singleton."""
    global _async_engine
    if _async_engine is None:
        _async_engine = get_async_engine()
    return _async_engine


def get_or_create_sync_engine():
    """Get or create the sync engine singleton."""
    global _sync_engine
    if _sync_engine is None:
        _sync_engine = get_sync_engine()
    return _sync_engine


async def get_async_session() -> AsyncGenerator[AsyncSession, None]:
    """Dependency for FastAPI — yields an async database session."""
    engine = get_or_create_async_engine()
    async_session = async_sessionmaker(engine, class_=AsyncSession, expire_on_commit=False)
    async with async_session() as session:
        try:
            yield session
        finally:
            await session.close()


def get_sync_session() -> Session:
    """Get a synchronous database session (for scripts)."""
    engine = get_or_create_sync_engine()
    sync_session = sessionmaker(engine)
    return sync_session()


async def init_db() -> None:
    """Initialize database — create tables if they don't exist."""
    from src.common.models import Base

    engine = get_or_create_async_engine()
    async with engine.begin() as conn:
        await conn.run_sync(Base.metadata.create_all)
    logger.info("Database tables initialized")


async def check_db_connection() -> bool:
    """Check if the database is reachable."""
    try:
        engine = get_or_create_async_engine()
        async with engine.connect() as conn:
            await conn.execute(text("SELECT 1"))
        return True
    except Exception as e:
        logger.error(f"Database connection failed: {e}")
        return False


async def close_db() -> None:
    """Close the async database engine."""
    global _async_engine
    if _async_engine is not None:
        await _async_engine.dispose()
        _async_engine = None
        logger.info("Database engine closed")
