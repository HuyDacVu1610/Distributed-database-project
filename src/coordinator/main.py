import logging
from pathlib import Path

from fastapi import FastAPI, WebSocket, WebSocketDisconnect
from fastapi.responses import HTMLResponse
from fastapi.staticfiles import StaticFiles

from src.common.db import check_db_connection, close_db, init_db
from src.coordinator.progress import progress_tracker
from src.coordinator.routes import router

logging.basicConfig(level=logging.INFO, format="%(asctime)s [%(name)s] %(levelname)s: %(message)s")
logger = logging.getLogger(__name__)

app = FastAPI(
    title="Coordinator — Join Executor",
    description="Distributed Hash Join Prototype: Orchestrates the Partitioned Hash Join pipeline "
    "with real-time progress visualization.",
    version="1.0.0",
)

app.include_router(router)

# Serve dashboard static files
static_dir = Path(__file__).parent / "static"
if static_dir.exists():
    app.mount("/dashboard", StaticFiles(directory=str(static_dir), html=True), name="dashboard")


@app.get("/health")
async def health_check() -> dict:
    """Health check endpoint for Docker healthcheck and monitoring."""
    db_ok = await check_db_connection()
    return {
        "status": "healthy" if db_ok else "degraded",
        "site": "coordinator",
        "service": "join_executor",
        "database": "connected" if db_ok else "disconnected",
        "dashboard_clients": len(progress_tracker._connections),
    }


@app.websocket("/ws")
async def websocket_endpoint(websocket: WebSocket) -> None:
    await progress_tracker.connect(websocket)
    try:
        # Keep connection alive — listen for client messages
        while True:
            data = await websocket.receive_text()
            # Client can send control messages (e.g., ping)
            if data == "ping":
                await websocket.send_text('{"event": "pong"}')
    except WebSocketDisconnect:
        progress_tracker.disconnect(websocket)


@app.on_event("startup")
async def startup_event() -> None:
    """Initialize database connection on startup."""
    logger.info("Coordinator starting up...")
    await init_db()
    logger.info("Coordinator ready — database initialized, dashboard available at /dashboard")


@app.on_event("shutdown")
async def shutdown_event() -> None:
    """Clean up resources on shutdown."""
    logger.info("Coordinator shutting down...")
    await close_db()
