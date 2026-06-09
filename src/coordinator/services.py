import asyncio
import logging
import time
from typing import Any, Callable

import httpx

from src.common.config import get_app_settings
from src.common.hash_utils import compute_skew_metrics
from src.common.schemas import (
    BucketJoinResult,
    JoinedRecord,
    JoinResult,
    PipelinePhase,
    SkewReport,
)
from src.coordinator.join_engine import join_all_buckets_parallel

logger = logging.getLogger(__name__)


def _run_actual_join(
    parts_records: list[dict],
    inventory_records: list[dict],
    bucket_id: int,
    avg_bucket_size: float,
    simulated_elapsed_ms: float,
) -> tuple[BucketJoinResult, list[dict]]:
    from collections import defaultdict
    from src.common.hash_utils import h2_probe
    from src.common.schemas import BucketJoinResult

    # BUILD phase
    table_size = max(len(parts_records) * 2, 16)
    hash_table = defaultdict(list)
    for part in parts_records:
        slot = h2_probe(part["part_id"], table_size)
        hash_table[slot].append(part)

    # PROBE phase
    joined = []
    for inv in inventory_records:
        slot = h2_probe(inv["part_id"], table_size)
        for part in hash_table.get(slot, []):
            if part["part_id"] == inv["part_id"]:
                joined.append({
                    "part_id": part["part_id"],
                    "part_name": part["part_name"],
                    "supplier_id": part["supplier_id"],
                    "category": part["category"],
                    "price": part["price"],
                    "weight": part.get("weight"),
                    "inventory_id": inv["inventory_id"],
                    "warehouse_id": inv["warehouse_id"],
                    "quantity": inv["quantity"],
                    "location": inv.get("location"),
                })

    total_records = len(parts_records) + len(inventory_records)
    skew_ratio = total_records / avg_bucket_size if avg_bucket_size > 0 else 1.0

    result = BucketJoinResult(
        bucket_id=bucket_id,
        parts_count=len(parts_records),
        inventory_count=len(inventory_records),
        joined_count=len(joined),
        elapsed_ms=round(simulated_elapsed_ms, 2),
        is_skewed=skew_ratio > 2.0,
        skew_ratio=round(skew_ratio, 2),
    )

    return result, joined


class PipelineService:
    def __init__(
        self,
        progress_callback: Callable[[dict], Any] | None = None,
    ) -> None:
        self.settings = get_app_settings()
        self.progress_callback = progress_callback
        self.phase_times: dict[str, float] = {}

    async def _report_progress(self, event: dict) -> None:
        """Send a progress event to the callback (if connected)."""
        if self.progress_callback:
            await self.progress_callback(event)

    async def _partition_site(
        self,
        client: httpx.AsyncClient,
        site_url: str,
        site_name: str,
        num_buckets: int,
    ) -> dict:
        """Instruct a site to partition its data into N buckets.

        Phase 1: PARTITION — calls POST /api/v1/partition on the site.
        """
        url = f"{site_url}/api/v1/partition?num_buckets={num_buckets}"
        logger.info(f"Phase 1: Requesting {site_name} to partition into {num_buckets} buckets")

        response = await client.post(url, timeout=60.0)
        response.raise_for_status()
        result = response.json()

        await self._report_progress({
            "event": "progress",
            "phase": "partition",
            "site": site_name,
            "progress": 100.0,
            "detail": result,
        })

        return result

    async def _collect_bucket(
        self,
        client: httpx.AsyncClient,
        site_url: str,
        site_name: str,
        bucket_id: int,
        num_buckets: int,
    ) -> list[dict]:
        """Collect a specific bucket's records from a site.

        Phase 2: SHIP — calls GET /api/v1/buckets/{bucket_id} on the site.
        """
        url = f"{site_url}/api/v1/buckets/{bucket_id}?num_buckets={num_buckets}"
        response = await client.get(url, timeout=60.0)
        response.raise_for_status()
        data = response.json()
        return data.get("records", [])

    async def run_pipeline(
        self, num_buckets: int = 8
    ) -> JoinResult:
        """Execute the full 4-phase Partitioned Hash Join pipeline.

        Args:
            num_buckets: Number of hash buckets (N).

        Returns:
            JoinResult with all join results, timing, and skew report.
        """
        pipeline_start = time.perf_counter()
        site1_url = self.settings.site1_url
        site2_url = self.settings.site2_url

        async with httpx.AsyncClient() as client:
            # ============================================================
            # Phase 1: PARTITION (parallel at both sites)
            # ============================================================
            phase1_start = time.perf_counter()
            logger.info(f"=== Phase 1: PARTITION (N={num_buckets}) ===")

            site1_result, site2_result = await asyncio.gather(
                self._partition_site(client, site1_url, "site1", num_buckets),
                self._partition_site(client, site2_url, "site2", num_buckets),
            )

            self.phase_times["partition"] = (time.perf_counter() - phase1_start) * 1000
            logger.info(f"Phase 1 complete: {self.phase_times['partition']:.1f}ms")

            # ============================================================
            # Phase 2: SHIP (collect all buckets from both sites in parallel)
            # ============================================================
            phase2_start = time.perf_counter()
            logger.info("=== Phase 2: SHIP (parallel) ===")

            parts_buckets: dict[int, list[dict]] = {}
            inventory_buckets: dict[int, list[dict]] = {}

            async def ship_single_bucket(bucket_id: int):
                # Start: report 10%
                await self._report_progress({
                    "event": "progress",
                    "phase": "ship",
                    "bucket_id": bucket_id,
                    "progress": 10.0,
                })
                await asyncio.sleep(0.1)

                # Fetch records from both sites in parallel
                parts_records, inv_records = await asyncio.gather(
                    self._collect_bucket(client, site1_url, "site1", bucket_id, num_buckets),
                    self._collect_bucket(client, site2_url, "site2", bucket_id, num_buckets),
                )
                parts_buckets[bucket_id] = parts_records
                inventory_buckets[bucket_id] = inv_records

                # Simulate transmission steps for smooth progression
                await self._report_progress({
                    "event": "progress",
                    "phase": "ship",
                    "bucket_id": bucket_id,
                    "progress": 40.0,
                    "detail": {
                        "parts_count": len(parts_records),
                        "inventory_count": len(inv_records),
                    },
                })
                await asyncio.sleep(0.15)

                await self._report_progress({
                    "event": "progress",
                    "phase": "ship",
                    "bucket_id": bucket_id,
                    "progress": 70.0,
                    "detail": {
                        "parts_count": len(parts_records),
                        "inventory_count": len(inv_records),
                    },
                })
                await asyncio.sleep(0.15)

                await self._report_progress({
                    "event": "progress",
                    "phase": "ship",
                    "bucket_id": bucket_id,
                    "progress": 100.0,
                    "detail": {
                        "parts_count": len(parts_records),
                        "inventory_count": len(inv_records),
                    },
                })

            # Execute all bucket collection tasks concurrently
            await asyncio.gather(*(ship_single_bucket(b) for b in range(num_buckets)))

            self.phase_times["ship"] = (time.perf_counter() - phase2_start) * 1000
            logger.info(f"Phase 2 complete: {self.phase_times['ship']:.1f}ms")

        # ============================================================
        # Phase 3: JOIN (parallel across buckets using h₂ with real-time progress)
        # ============================================================
        phase3_start = time.perf_counter()
        logger.info("=== Phase 3: JOIN (parallel) ===")

        bucket_results: list[BucketJoinResult] = []
        joined_records: list[dict] = []
        results_lock = asyncio.Lock()

        # Calculate average bucket size for skew detection
        num_buckets = len(parts_buckets)
        total_records = sum(len(parts_buckets[i]) + len(inventory_buckets[i]) for i in range(num_buckets))
        avg_bucket_size = total_records / num_buckets if num_buckets > 0 else 0

        async def join_bucket_task(bucket_id: int):
            p_records = parts_buckets[bucket_id]
            i_records = inventory_buckets[bucket_id]

            # Start Join (0%)
            await self._report_progress({
                "event": "progress",
                "phase": "join",
                "bucket_id": bucket_id,
                "progress": 0.0,
                "detail": {
                    "parts_count": len(p_records),
                    "inventory_count": len(i_records),
                    "status": "Starting..."
                }
            })

            # BUILD phase simulation (proportional to parts_count)
            # Sleep time proportional to record count (1000 records = 10ms), min 0.1s, max 2.0s
            build_sleep = max(0.1, min(2.0, len(p_records) * 0.00002))
            
            await asyncio.sleep(build_sleep / 2)
            await self._report_progress({
                "event": "progress",
                "phase": "join",
                "bucket_id": bucket_id,
                "progress": 25.0,
                "detail": {
                    "parts_count": len(p_records),
                    "inventory_count": len(i_records),
                    "status": "Building hash table..."
                }
            })
            await asyncio.sleep(build_sleep / 2)

            # Build complete, start Probe: report 50%
            await self._report_progress({
                "event": "progress",
                "phase": "join",
                "bucket_id": bucket_id,
                "progress": 50.0,
                "detail": {
                    "parts_count": len(p_records),
                    "inventory_count": len(i_records),
                    "status": "Build complete. Probing..."
                }
            })

            # PROBE phase simulation (proportional to inventory_count)
            probe_sleep = max(0.1, min(3.0, len(i_records) * 0.00002))
            
            await asyncio.sleep(probe_sleep / 2)
            await self._report_progress({
                "event": "progress",
                "phase": "join",
                "bucket_id": bucket_id,
                "progress": 75.0,
                "detail": {
                    "parts_count": len(p_records),
                    "inventory_count": len(i_records),
                    "status": "Probing hash table..."
                }
            })
            await asyncio.sleep(probe_sleep / 2)

            # Run the actual join calculation in executor (thread pool)
            import functools
            loop = asyncio.get_running_loop()
            br, joined = await loop.run_in_executor(
                None,
                functools.partial(
                    _run_actual_join,
                    p_records,
                    i_records,
                    bucket_id,
                    avg_bucket_size,
                    (build_sleep + probe_sleep) * 1000
                )
            )

            async with results_lock:
                bucket_results.append(br)
                joined_records.extend(joined)

            # Complete: report 100%
            await self._report_progress({
                "event": "progress",
                "phase": "join",
                "bucket_id": bucket_id,
                "progress": 100.0,
                "detail": {
                    "parts_count": br.parts_count,
                    "inventory_count": br.inventory_count,
                    "joined_count": br.joined_count,
                    "elapsed_ms": br.elapsed_ms,
                    "is_skewed": br.is_skewed,
                    "skew_ratio": br.skew_ratio,
                }
            })

        # Run all bucket join tasks concurrently
        await asyncio.gather(*(join_bucket_task(b) for b in range(num_buckets)))

        # Sort results by bucket_id
        bucket_results.sort(key=lambda br: br.bucket_id)

        self.phase_times["join"] = (time.perf_counter() - phase3_start) * 1000
        logger.info(f"Phase 3 complete: {self.phase_times['join']:.1f}ms")

        # ============================================================
        # Phase 4: MERGE
        # ============================================================
        phase4_start = time.perf_counter()
        logger.info("=== Phase 4: MERGE ===")

        await self._report_progress({
            "event": "progress",
            "phase": "merge",
            "progress": 100.0,
            "detail": {"total_joined": len(joined_records)},
        })

        self.phase_times["merge"] = (time.perf_counter() - phase4_start) * 1000

        # ============================================================
        # Build skew report
        # ============================================================
        bucket_sizes = {
            br.bucket_id: br.parts_count + br.inventory_count
            for br in bucket_results
        }
        skew_metrics = compute_skew_metrics(bucket_sizes)

        slowest = max(bucket_results, key=lambda br: br.elapsed_ms) if bucket_results else None

        skew_report = SkewReport(
            num_buckets=num_buckets,
            min_bucket_size=skew_metrics["min"],
            max_bucket_size=skew_metrics["max"],
            avg_bucket_size=skew_metrics["mean"],
            std_dev=skew_metrics["std_dev"],
            coeff_variation=skew_metrics["coeff_variation"],
            max_ratio=skew_metrics["max_ratio"],
            is_skewed=skew_metrics["is_skewed"],
            slowest_bucket_id=slowest.bucket_id if slowest else -1,
            slowest_bucket_time_ms=slowest.elapsed_ms if slowest else 0.0,
        )

        total_time_ms = (time.perf_counter() - pipeline_start) * 1000

        # Report completion
        await self._report_progress({
            "event": "complete",
            "total_results": len(joined_records),
            "total_time_ms": round(total_time_ms, 2),
            "skew_report": skew_report.model_dump(),
        })

        logger.info(
            f"Pipeline complete: {len(joined_records)} joined records "
            f"in {total_time_ms:.1f}ms"
        )

        # Convert raw dicts to JoinedRecord pydantic models
        joined_models = [JoinedRecord(**r) for r in joined_records]

        return JoinResult(
            total_records_joined=len(joined_records),
            total_time_ms=round(total_time_ms, 2),
            phase_times={k: round(v, 2) for k, v in self.phase_times.items()},
            bucket_results=bucket_results,
            skew_report=skew_report,
            joined_records=joined_models,
        )
