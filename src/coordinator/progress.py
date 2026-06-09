"""Coordinator: Pipeline progress tracker for WebSocket events.

Manages WebSocket connections and provides the progress callback
used by PipelineService to push real-time updates to the dashboard.

Each phase reports normalized progress (0–100%):
  PARTITION: records_hashed / total_records × 100 (per site)
  SHIP:      buckets_received / total_buckets × 100
  JOIN:      buckets_joined / total_buckets × 100 (per bucket)
  MERGE:     results_merged / total_bucket_results × 100
"""

import json
import logging
from typing import Any

from fastapi import WebSocket

logger = logging.getLogger(__name__)


class ProgressTracker:
    """Manages WebSocket connections and broadcasts pipeline progress events.

    Usage:
        tracker = ProgressTracker()

        # In WebSocket endpoint:
        await tracker.connect(websocket)

        # In pipeline service:
        service = PipelineService(progress_callback=tracker.broadcast)
    """

    def __init__(self) -> None:
        self._connections: list[WebSocket] = []

    async def connect(self, websocket: WebSocket) -> None:
        """Accept a WebSocket connection and register it for updates."""
        await websocket.accept()
        self._connections.append(websocket)
        logger.info(f"Dashboard connected ({len(self._connections)} active)")

    def disconnect(self, websocket: WebSocket) -> None:
        """Remove a WebSocket connection."""
        if websocket in self._connections:
            self._connections.remove(websocket)
        logger.info(f"Dashboard disconnected ({len(self._connections)} active)")

    @property
    def has_connections(self) -> bool:
        """Check if any dashboard clients are connected."""
        return len(self._connections) > 0

    async def broadcast(self, event: dict) -> None:
        """Broadcast a progress event to all connected clients.

        Events follow the WebSocket Event Protocol from SPEC.md:
        - progress: {event, phase, site?, bucket_id?, progress, detail}
        - complete: {event, total_results, total_time_ms, skew_report}
        - error:    {event, phase?, message, detail}

        Args:
            event: Dictionary following the event protocol.
        """
        if not self._connections:
            return

        message = json.dumps(event, default=str)
        disconnected: list[WebSocket] = []

        for ws in self._connections:
            try:
                await ws.send_text(message)
            except Exception:
                disconnected.append(ws)

        for ws in disconnected:
            self.disconnect(ws)

    async def send_to(self, websocket: WebSocket, event: dict) -> None:
        """Send an event to a specific client."""
        try:
            message = json.dumps(event, default=str)
            await websocket.send_text(message)
        except Exception:
            self.disconnect(websocket)


# Global tracker instance
progress_tracker = ProgressTracker()
