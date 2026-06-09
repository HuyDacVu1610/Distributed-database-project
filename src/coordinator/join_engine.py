import logging
import time
from collections import defaultdict
from concurrent.futures import ProcessPoolExecutor, as_completed

from src.common.hash_utils import h2_probe
from src.common.schemas import BucketJoinResult, JoinedRecord

logger = logging.getLogger(__name__)


def join_single_bucket(
    parts_records: list[dict],
    inventory_records: list[dict],
    bucket_id: int,
    avg_bucket_size: float = 0.0,
) -> BucketJoinResult:
    start_time = time.perf_counter()

    # BUILD phase: build hash table from Parts using h₂
    # Table size = 2x the number of parts records (load factor 0.5)
    table_size = max(len(parts_records) * 2, 16)
    hash_table: dict[int, list[dict]] = defaultdict(list)

    for part in parts_records:
        slot = h2_probe(part["part_id"], table_size)
        hash_table[slot].append(part)

    # PROBE phase: scan Inventory, lookup in hash table using h₂
    joined: list[dict] = []
    for inv in inventory_records:
        slot = h2_probe(inv["part_id"], table_size)
        # Check all parts in this slot (handle h₂ collisions)
        for part in hash_table.get(slot, []):
            if part["part_id"] == inv["part_id"]:
                # Emit joined record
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

    elapsed_ms = (time.perf_counter() - start_time) * 1000

    # Detect skew: is this bucket significantly larger than average?
    total_records = len(parts_records) + len(inventory_records)
    skew_ratio = total_records / avg_bucket_size if avg_bucket_size > 0 else 1.0

    return BucketJoinResult(
        bucket_id=bucket_id,
        parts_count=len(parts_records),
        inventory_count=len(inventory_records),
        joined_count=len(joined),
        elapsed_ms=round(elapsed_ms, 2),
        is_skewed=skew_ratio > 2.0,
        skew_ratio=round(skew_ratio, 2),
    )


def _join_bucket_worker(args: tuple) -> tuple[int, BucketJoinResult, list[dict]]:
    parts_records, inventory_records, bucket_id, avg_bucket_size = args

    start_time = time.perf_counter()

    # BUILD phase
    table_size = max(len(parts_records) * 2, 16)
    hash_table: dict[int, list[dict]] = defaultdict(list)

    for part in parts_records:
        slot = h2_probe(part["part_id"], table_size)
        hash_table[slot].append(part)

    # PROBE phase
    joined: list[dict] = []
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

    elapsed_ms = (time.perf_counter() - start_time) * 1000
    total_records = len(parts_records) + len(inventory_records)
    skew_ratio = total_records / avg_bucket_size if avg_bucket_size > 0 else 1.0

    result = BucketJoinResult(
        bucket_id=bucket_id,
        parts_count=len(parts_records),
        inventory_count=len(inventory_records),
        joined_count=len(joined),
        elapsed_ms=round(elapsed_ms, 2),
        is_skewed=skew_ratio > 2.0,
        skew_ratio=round(skew_ratio, 2),
    )

    return bucket_id, result, joined


def join_all_buckets_parallel(
    parts_buckets: dict[int, list[dict]],
    inventory_buckets: dict[int, list[dict]],
    max_workers: int | None = None,
) -> tuple[list[BucketJoinResult], list[dict]]:
    num_buckets = max(len(parts_buckets), len(inventory_buckets))

    # Calculate average bucket size for skew detection
    total_records = sum(
        len(parts_buckets.get(i, [])) + len(inventory_buckets.get(i, []))
        for i in range(num_buckets)
    )
    avg_bucket_size = total_records / num_buckets if num_buckets > 0 else 0

    # Prepare worker arguments
    worker_args = [
        (
            parts_buckets.get(i, []),
            inventory_buckets.get(i, []),
            i,
            avg_bucket_size,
        )
        for i in range(num_buckets)
    ]

    bucket_results: list[BucketJoinResult] = []
    all_joined: list[dict] = []

    # Execute joins in parallel
    with ProcessPoolExecutor(max_workers=max_workers) as executor:
        futures = {
            executor.submit(_join_bucket_worker, args): args[2]
            for args in worker_args
        }

        for future in as_completed(futures):
            bucket_id, result, joined = future.result()
            bucket_results.append(result)
            all_joined.extend(joined)

            if result.is_skewed:
                logger.warning(
                    f"⚠️ SKEW DETECTED: Bucket {bucket_id} has "
                    f"{result.skew_ratio:.1f}x the average size "
                    f"({result.parts_count}P + {result.inventory_count}I records, "
                    f"{result.elapsed_ms:.1f}ms)"
                )

    # Sort results by bucket_id
    bucket_results.sort(key=lambda r: r.bucket_id)

    return bucket_results, all_joined


def join_all_buckets_sequential(
    parts_buckets: dict[int, list[dict]],
    inventory_buckets: dict[int, list[dict]],
) -> tuple[list[BucketJoinResult], list[dict]]:
    num_buckets = max(len(parts_buckets), len(inventory_buckets))
    total_records = sum(
        len(parts_buckets.get(i, [])) + len(inventory_buckets.get(i, []))
        for i in range(num_buckets)
    )
    avg_bucket_size = total_records / num_buckets if num_buckets > 0 else 0

    bucket_results: list[BucketJoinResult] = []
    all_joined: list[dict] = []

    for i in range(num_buckets):
        result = join_single_bucket(
            parts_buckets.get(i, []),
            inventory_buckets.get(i, []),
            bucket_id=i,
            avg_bucket_size=avg_bucket_size,
        )
        bucket_results.append(result)

        # Re-run to get joined records (join_single_bucket only returns stats)
        # For efficiency, we inline the join here
        table_size = max(len(parts_buckets.get(i, [])) * 2, 16)
        hash_table: dict[int, list[dict]] = defaultdict(list)
        for part in parts_buckets.get(i, []):
            slot = h2_probe(part["part_id"], table_size)
            hash_table[slot].append(part)

        for inv in inventory_buckets.get(i, []):
            slot = h2_probe(inv["part_id"], table_size)
            for part in hash_table.get(slot, []):
                if part["part_id"] == inv["part_id"]:
                    all_joined.append({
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

    return bucket_results, all_joined
