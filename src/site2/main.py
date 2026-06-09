"""Site 2: Inventory Database Service — FastAPI Application.

This site stores the Inventory relation and provides endpoints for:
- Listing inventory data
- Partitioning records into N buckets using h₁
- Shipping individual buckets to the Coordinator

Theory Reference: Özsu & Valduriez, Ch. 1
Site 2 holds the Inventory fragment of the distributed database.
"""

import logging

from fastapi import FastAPI

from src.common.db import check_db_connection, close_db, init_db
from src.site2.routes import router

logging.basicConfig(level=logging.INFO, format="%(asctime)s [%(name)s] %(levelname)s: %(message)s")
logger = logging.getLogger(__name__)

app = FastAPI(
    title="Site 2 — Inventory Database",
    description="Distributed Hash Join Prototype: Inventory data site. "
    "Stores the Inventory relation and partitions data using h₁ for distributed hash join.",
    version="1.0.0",
)

app.include_router(router)


@app.get("/health")
async def health_check() -> dict:
    """Health check endpoint for Docker healthcheck and monitoring."""
    db_ok = await check_db_connection()
    return {
        "status": "healthy" if db_ok else "degraded",
        "site": "site2",
        "service": "inventory",
        "database": "connected" if db_ok else "disconnected",
    }


@app.on_event("startup")
async def startup_event() -> None:
    """Initialize database connection and create tables on startup."""
    logger.info("Site 2 (Inventory) starting up...")
    await init_db()
    logger.info("Site 2 (Inventory) ready — database initialized")


@app.on_event("shutdown")
async def shutdown_event() -> None:
    """Clean up resources on shutdown."""
    logger.info("Site 2 (Inventory) shutting down...")
    await close_db()
