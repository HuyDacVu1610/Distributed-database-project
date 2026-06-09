"""Site 1: Parts Database Service — FastAPI Application.

This site stores the Parts relation and provides endpoints for:
- Listing parts data
- Partitioning records into N buckets using h₁
- Shipping individual buckets to the Coordinator

Theory Reference: Özsu & Valduriez, Ch. 1
"A distributed database is a collection of multiple, logically
interrelated databases distributed over a computer network."
Site 1 holds the Parts fragment of the distributed database.
"""

import logging

from fastapi import FastAPI

from src.common.db import check_db_connection, close_db, init_db
from src.site1.routes import router

logging.basicConfig(level=logging.INFO, format="%(asctime)s [%(name)s] %(levelname)s: %(message)s")
logger = logging.getLogger(__name__)

app = FastAPI(
    title="Site 1 — Parts Database",
    description="Distributed Hash Join Prototype: Parts data site. "
    "Stores the Parts relation and partitions data using h₁ for distributed hash join.",
    version="1.0.0",
)

app.include_router(router)


@app.get("/health")
async def health_check() -> dict:
    """Health check endpoint for Docker healthcheck and monitoring."""
    db_ok = await check_db_connection()
    return {
        "status": "healthy" if db_ok else "degraded",
        "site": "site1",
        "service": "parts",
        "database": "connected" if db_ok else "disconnected",
    }


@app.on_event("startup")
async def startup_event() -> None:
    """Initialize database connection and create tables on startup."""
    logger.info("Site 1 (Parts) starting up...")
    await init_db()
    logger.info("Site 1 (Parts) ready — database initialized")


@app.on_event("shutdown")
async def shutdown_event() -> None:
    """Clean up resources on shutdown."""
    logger.info("Site 1 (Parts) shutting down...")
    await close_db()
