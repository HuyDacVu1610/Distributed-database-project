import logging
import time

from fastapi import APIRouter, Depends, HTTPException, Query
from sqlalchemy import func, select
from sqlalchemy.ext.asyncio import AsyncSession

from src.common.db import get_async_session
from src.common.models import Part
from src.common.schemas import BucketMetadata, BucketPayload, PartitionResult, PartRecord
from src.site1.services import PartitionService

logger = logging.getLogger(__name__)

router = APIRouter(prefix="/api/v1", tags=["Site 1 — Parts"])


@router.get("/parts", response_model=list[PartRecord])
async def list_parts(
    skip: int = Query(0, ge=0),
    limit: int = Query(100, ge=1, le=10000),
    session: AsyncSession = Depends(get_async_session),
) -> list[PartRecord]:
    result = await session.execute(
        select(Part).offset(skip).limit(limit)
    )
    parts = result.scalars().all()
    return [PartRecord(**p.to_dict()) for p in parts]


@router.get("/parts/count")
async def count_parts(
    session: AsyncSession = Depends(get_async_session),
) -> dict:
    """Get the total number of parts records."""
    result = await session.execute(select(func.count(Part.part_id)))
    count = result.scalar_one()
    return {"count": count, "relation": "parts", "site": "site1"}


@router.post("/partition", response_model=PartitionResult)
async def partition_parts(
    num_buckets: int = Query(8, ge=2, le=64, description="Number of hash buckets (N)"),
    session: AsyncSession = Depends(get_async_session),
) -> PartitionResult:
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
        f"Partitioned {total_records} parts into {num_buckets} buckets "
        f"in {elapsed_ms:.1f}ms"
    )

    return PartitionResult(
        site="site1",
        relation="parts",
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
    if bucket_id < 0 or bucket_id >= num_buckets:
        raise HTTPException(
            status_code=400,
            detail=f"bucket_id must be in [0, {num_buckets}), got {bucket_id}",
        )

    service = PartitionService(session)
    records = await service.get_bucket_records(bucket_id, num_buckets)

    return BucketPayload(
        bucket_id=bucket_id,
        source_site="site1",
        relation="parts",
        records=[r.to_dict() for r in records],
        record_count=len(records),
        hash_function="h1_sha256",
        num_buckets=num_buckets,
    )
