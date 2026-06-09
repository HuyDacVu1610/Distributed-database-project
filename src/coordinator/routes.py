"""Coordinator: API route handlers.

Provides endpoints for:
- Triggering the join pipeline
- Retrieving results and skew reports
- Progress is broadcast via progress_tracker (WebSocket)
"""

import logging

from fastapi import APIRouter

from src.common.schemas import JoinResult, TriggerJoinRequest
from src.coordinator.progress import progress_tracker
from src.coordinator.services import PipelineService

logger = logging.getLogger(__name__)

router = APIRouter(prefix="/api/v1", tags=["Coordinator"])

# Store for pipeline results (in-memory)
_pipeline_results: dict[str, JoinResult] = {}


@router.post("/trigger-join")
async def trigger_join(request: TriggerJoinRequest = None) -> dict:
    """Trigger the full Partitioned Hash Join pipeline.

    Orchestrates all 4 phases:
    1. PARTITION — both sites hash their data into N buckets using h₁
    2. SHIP — collect all buckets from both sites
    3. JOIN — join corresponding bucket pairs using h₂ (parallel)
    4. MERGE — combine results

    Progress is pushed in real-time via the shared progress_tracker
    to all connected WebSocket clients at /ws.

    Args:
        request: Join configuration (num_buckets, distribution type).

    Returns:
        Summary of the join result.
    """
    if request is None:
        request = TriggerJoinRequest()

    logger.info(
        f"Triggering join pipeline: buckets={request.num_buckets}, "
        f"distribution={request.distribution}"
    )

    # Use the SAME progress_tracker that main.py's /ws endpoint uses.
    # This ensures WebSocket clients receive events during the pipeline.
    service = PipelineService(progress_callback=progress_tracker.broadcast)

    try:
        result = await service.run_pipeline(num_buckets=request.num_buckets)

        # Store result for later retrieval
        _pipeline_results["latest"] = result

        return {
            "status": "completed",
            "total_records_joined": result.total_records_joined,
            "total_time_ms": result.total_time_ms,
            "phase_times": result.phase_times,
            "skew_report": result.skew_report.model_dump(),
            "bucket_summary": [
                {
                    "bucket_id": br.bucket_id,
                    "parts": br.parts_count,
                    "inventory": br.inventory_count,
                    "joined": br.joined_count,
                    "time_ms": br.elapsed_ms,
                    "skewed": br.is_skewed,
                }
                for br in result.bucket_results
            ],
        }
    except Exception as e:
        logger.error(f"Pipeline failed: {e}", exc_info=True)
        await progress_tracker.broadcast({
            "event": "error",
            "message": str(e),
        })
        return {"status": "error", "message": str(e)}


@router.get("/results")
async def get_results(
    skip: int = 0, limit: int = 100
) -> dict:
    """Get the latest join results (paginated)."""
    result = _pipeline_results.get("latest")
    if not result:
        return {"status": "no_results", "message": "No pipeline has been run yet"}

    records = result.joined_records[skip : skip + limit]
    return {
        "status": "ok",
        "total": result.total_records_joined,
        "showing": len(records),
        "skip": skip,
        "limit": limit,
        "records": [r.model_dump() for r in records],
    }


@router.get("/results/summary")
async def get_results_summary() -> dict:
    """Get summary statistics from the latest pipeline run."""
    result = _pipeline_results.get("latest")
    if not result:
        return {"status": "no_results", "message": "No pipeline has been run yet"}

    return {
        "status": "ok",
        "total_records_joined": result.total_records_joined,
        "total_time_ms": result.total_time_ms,
        "phase_times": result.phase_times,
        "skew_report": result.skew_report.model_dump(),
        "bucket_results": [br.model_dump() for br in result.bucket_results],
    }
