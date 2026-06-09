"""Benchmark script — measures performance across multiple configurations.

Runs the distributed hash join with different bucket counts and skew
distributions, recording per-phase timing and skew metrics.

Usage:
    python scripts/benchmark.py
    python scripts/benchmark.py --buckets=4,8,16,32 --distributions=uniform,zipf
"""

import argparse
import csv
import json
import sys
import time
from collections import defaultdict
from pathlib import Path

sys.path.insert(0, str(Path(__file__).parent.parent))

import numpy as np

from src.common.hash_utils import compute_bucket_distribution, compute_skew_metrics, h1_partition
from src.coordinator.join_engine import join_all_buckets_parallel, join_all_buckets_sequential


def load_csv(filepath: str) -> list[dict]:
    """Load records from CSV."""
    with open(filepath, "r", encoding="utf-8") as f:
        return list(csv.DictReader(f))


def normalize_records(parts: list[dict], inventory: list[dict]) -> None:
    """Convert string CSV values to proper types."""
    for p in parts:
        p["part_id"] = int(p["part_id"])
        p["price"] = float(p["price"])
        p["weight"] = float(p.get("weight", 0))
        p["supplier_id"] = int(p["supplier_id"])
    for inv in inventory:
        inv["part_id"] = int(inv["part_id"])
        inv["inventory_id"] = int(inv["inventory_id"])
        inv["warehouse_id"] = int(inv["warehouse_id"])
        inv["quantity"] = int(inv["quantity"])


def run_benchmark(
    parts: list[dict],
    inventory: list[dict],
    num_buckets: int,
    mode: str = "parallel",
) -> dict:
    """Run a single benchmark configuration.

    Args:
        parts: Parts records.
        inventory: Inventory records.
        num_buckets: Number of hash buckets (N).
        mode: "parallel" or "sequential".

    Returns:
        Dictionary with benchmark results.
    """
    # Phase 1: PARTITION
    t_partition_start = time.perf_counter()
    parts_buckets: dict[int, list[dict]] = {i: [] for i in range(num_buckets)}
    inv_buckets: dict[int, list[dict]] = {i: [] for i in range(num_buckets)}

    for p in parts:
        bid = h1_partition(p["part_id"], num_buckets)
        parts_buckets[bid].append(p)

    for inv in inventory:
        bid = h1_partition(inv["part_id"], num_buckets)
        inv_buckets[bid].append(inv)

    t_partition = (time.perf_counter() - t_partition_start) * 1000

    # Phase 3: JOIN
    t_join_start = time.perf_counter()
    if mode == "parallel":
        bucket_results, joined = join_all_buckets_parallel(parts_buckets, inv_buckets)
    else:
        bucket_results, joined = join_all_buckets_sequential(parts_buckets, inv_buckets)
    t_join = (time.perf_counter() - t_join_start) * 1000

    total_time = t_partition + t_join

    # Skew metrics
    bucket_sizes = {br.bucket_id: br.parts_count + br.inventory_count for br in bucket_results}
    skew_metrics = compute_skew_metrics(bucket_sizes)

    slowest = max(bucket_results, key=lambda br: br.elapsed_ms)
    fastest = min(bucket_results, key=lambda br: br.elapsed_ms)

    return {
        "num_buckets": num_buckets,
        "mode": mode,
        "total_parts": len(parts),
        "total_inventory": len(inventory),
        "total_joined": len(joined),
        "total_time_ms": round(total_time, 2),
        "partition_time_ms": round(t_partition, 2),
        "join_time_ms": round(t_join, 2),
        "slowest_bucket": {
            "id": slowest.bucket_id,
            "time_ms": slowest.elapsed_ms,
            "size": slowest.parts_count + slowest.inventory_count,
        },
        "fastest_bucket": {
            "id": fastest.bucket_id,
            "time_ms": fastest.elapsed_ms,
            "size": fastest.parts_count + fastest.inventory_count,
        },
        "skew": skew_metrics,
        "bucket_details": [
            {
                "bucket_id": br.bucket_id,
                "parts": br.parts_count,
                "inventory": br.inventory_count,
                "joined": br.joined_count,
                "time_ms": br.elapsed_ms,
                "is_skewed": br.is_skewed,
                "skew_ratio": br.skew_ratio,
            }
            for br in bucket_results
        ],
    }


def main() -> None:
    parser = argparse.ArgumentParser(description="Benchmark Distributed Hash Join")
    parser.add_argument("--buckets", type=str, default="4,8,16,32",
                        help="Comma-separated bucket counts")
    parser.add_argument("--distributions", type=str, default="uniform,zipf",
                        help="Comma-separated distribution types")
    parser.add_argument("--output", type=str, default="results/benchmark.json")
    args = parser.parse_args()

    bucket_counts = [int(b) for b in args.buckets.split(",")]
    distributions = args.distributions.split(",")

    # Data directory mapping
    data_dirs = {
        "uniform": "data",
        "zipf": "data/skewed/zipf_f2.0",
        "hotspot": "data/skewed/hotspot_f10.0",
    }

    results = []

    print("=" * 60)
    print("  DISTRIBUTED HASH JOIN - BENCHMARK")
    print("=" * 60)

    for dist in distributions:
        data_dir = Path(data_dirs.get(dist, f"data/skewed/{dist}"))
        parts_csv = data_dir / "parts.csv"
        inventory_csv = data_dir / "inventory.csv"

        if not parts_csv.exists():
            print(f"\n[!] Skipping {dist}: {parts_csv} not found")
            print(f"  Run: python scripts/generate_data.py --skew={dist}")
            continue

        print(f"\n{'-' * 60}")
        print(f"  Distribution: {dist.upper()}")
        print(f"  Data: {data_dir}")
        print(f"{'-' * 60}")

        parts = load_csv(str(parts_csv))
        inventory = load_csv(str(inventory_csv))
        normalize_records(parts, inventory)

        for n_buckets in bucket_counts:
            for mode in ["sequential", "parallel"]:
                print(f"\n  N={n_buckets:2d} | {mode:10s} | ", end="", flush=True)

                result = run_benchmark(parts, inventory, n_buckets, mode)
                result["distribution"] = dist
                results.append(result)

                slowest = result["slowest_bucket"]
                fastest = result["fastest_bucket"]
                print(
                    f"Total: {result['total_time_ms']:8.1f}ms | "
                    f"Join: {result['join_time_ms']:8.1f}ms | "
                    f"Joined: {result['total_joined']:6d} | "
                    f"Skew: {result['skew']['max_ratio']:5.1f}x | "
                    f"Slowest: B{slowest['id']}({slowest['time_ms']:.1f}ms)"
                )

    # Save results
    output_path = Path(args.output)
    output_path.parent.mkdir(parents=True, exist_ok=True)
    with open(output_path, "w", encoding="utf-8") as f:
        json.dump(results, f, indent=2)
    print(f"\n[OK] Results saved to {output_path}")
    print(f"   Total configurations: {len(results)}")


if __name__ == "__main__":
    main()
