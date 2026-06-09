"""Site 2: Inventory — API route handlers.

Provides endpoints for:
- Listing inventory data
- Partitioning records into N buckets using h₁
- Retrieving and shipping individual buckets to the Coordinator

Theory Reference: Özsu & Valduriez, Ch. 4 — "Ship whole" strategy.
Site 2 uses the SAME h₁ as Site 1 to guarantee matching part_id
values land in corresponding bucket pairs.
"""

import logging
import time

from fastapi import APIRouter, Depends, HTTPException, Query
from sqlalchemy import func, select
from sqlalchemy.ext.asyncio import AsyncSession

from src.common.db import get_async_session
from src.common.models import Inventory
from src.common.schemas import BucketMetadata, BucketPayload, InventoryRecord, PartitionResult
from src.site2.services import PartitionService

logger = logging.getLogger(__name__)

router = APIRouter(prefix="/api/v1", tags=["Site 2 — Inventory"])


@router.get("/inventory", response_model=list[InventoryRecord])
async def list_inventory(
    skip: int = Query(0, ge=0),
    limit: int = Query(100, ge=1, le=10000),
    session: AsyncSession = Depends(get_async_session),
) -> list[InventoryRecord]:
    """List all inventory records with pagination."""
    result = await session.execute(
        select(Inventory).offset(skip).limit(limit)
    )
    items = result.scalars().all()
    return [InventoryRecord(**item.to_dict()) for item in items]


@router.get("/inventory/count")
async def count_inventory(
    session: AsyncSession = Depends(get_async_session),
) -> dict:
    """Get the total number of inventory records."""
    result = await session.execute(select(func.count(Inventory.inventory_id)))
    count = result.scalar_one()
    return {"count": count, "relation": "inventory", "site": "site2"}


@router.post("/partition", response_model=PartitionResult)
async def partition_inventory(
    num_buckets: int = Query(8, ge=2, le=64, description="Number of hash buckets (N)"),
    session: AsyncSession = Depends(get_async_session),
) -> PartitionResult:
    """Partition all inventory into N buckets using h₁ (partition hash).

    This is Phase 1 of the Partitioned Hash Join pipeline.
    Each record is assigned to bucket b = h₁(part_id) % N.

    CRITICAL: Uses the SAME h₁ function as Site 1 to ensure
    matching part_id values end up in corresponding buckets.

    Args:
        num_buckets: Number of buckets to partition into.
        session: Database session (injected).

    Returns:
        PartitionResult with bucket metadata.
    """
    start_time = time.perf_counter()

    service = PartitionService(session)
    buckets = await service.partition_all(num_buckets)

    elapsed_ms = (time.perf_counter() - start_time) * 1000

    bucket_metadata = [
        BucketMetadata(
            bucket_id=bid,
            record_count=len(records),
        )
        for bid, records in sorted(buckets.items())
    ]

    total_records = sum(bm.record_count for bm in bucket_metadata)
    logger.info(
        f"Partitioned {total_records} inventory records into {num_buckets} buckets "
        f"in {elapsed_ms:.1f}ms"
    )

    return PartitionResult(
        site="site2",
        relation="inventory",
        num_buckets=num_buckets,
        total_records=total_records,
        buckets=bucket_metadata,
        elapsed_ms=round(elapsed_ms, 2),
    )


@router.get("/buckets/{bucket_id}")
async def get_bucket(
    bucket_id: int,
    num_buckets: int = Query(8, ge=2, le=64),
    session: AsyncSession = Depends(get_async_session),
) -> BucketPayload:
    """Get all inventory records in a specific bucket.

    Used by the Coordinator during Phase 2 (SHIP) to collect
    bucket data from this site.
    """
    if bucket_id < 0 or bucket_id >= num_buckets:
        raise HTTPException(
            status_code=400,
            detail=f"bucket_id must be in [0, {num_buckets}), got {bucket_id}",
        )

    service = PartitionService(session)
    records = await service.get_bucket_records(bucket_id, num_buckets)

    return BucketPayload(
        bucket_id=bucket_id,
        source_site="site2",
        relation="inventory",
        records=[r.to_dict() for r in records],
        record_count=len(records),
        hash_function="h1_sha256",
        num_buckets=num_buckets,
    )
