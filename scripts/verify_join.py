"""Verify distributed join correctness against centralized join.

Loads CSV data, runs the distributed hash join locally (without HTTP),
and compares results against a naive centralized nested-loop join.

Usage:
    python scripts/verify_join.py
    python scripts/verify_join.py --data-dir=data/skewed/zipf_f2.0 --buckets=16
"""

import argparse
import csv
import sys
import time
from pathlib import Path

sys.path.insert(0, str(Path(__file__).parent.parent))

from src.common.hash_utils import h1_partition
from src.coordinator.join_engine import join_all_buckets_sequential


def load_csv(filepath: str) -> list[dict]:
    """Load records from CSV file."""
    with open(filepath, "r", encoding="utf-8") as f:
        return list(csv.DictReader(f))


def centralized_join(parts: list[dict], inventory: list[dict]) -> set[tuple]:
    """Naive nested-loop join (ground truth)."""
    result = set()
    for p in parts:
        for inv in inventory:
            if str(p["part_id"]) == str(inv["part_id"]):
                result.add((int(p["part_id"]), int(inv["inventory_id"])))
    return result


def distributed_join(parts: list[dict], inventory: list[dict], num_buckets: int) -> set[tuple]:
    """Run the distributed hash join locally."""
    # Normalize types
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

    # Partition using h₁
    parts_buckets: dict[int, list[dict]] = {i: [] for i in range(num_buckets)}
    inv_buckets: dict[int, list[dict]] = {i: [] for i in range(num_buckets)}

    for p in parts:
        bid = h1_partition(p["part_id"], num_buckets)
        parts_buckets[bid].append(p)

    for inv in inventory:
        bid = h1_partition(inv["part_id"], num_buckets)
        inv_buckets[bid].append(inv)

    # Join
    _, joined = join_all_buckets_sequential(parts_buckets, inv_buckets)

    return {(r["part_id"], r["inventory_id"]) for r in joined}


def main() -> None:
    parser = argparse.ArgumentParser(description="Verify distributed join correctness")
    parser.add_argument("--data-dir", type=str, default="data")
    parser.add_argument("--buckets", type=int, default=8)
    args = parser.parse_args()

    data_dir = Path(args.data_dir)
    parts_csv = data_dir / "parts.csv"
    inventory_csv = data_dir / "inventory.csv"

    print("=== Join Verification ===")
    print(f"Data: {data_dir}, Buckets: {args.buckets}")

    parts = load_csv(str(parts_csv))
    inventory = load_csv(str(inventory_csv))
    print(f"Loaded {len(parts)} parts, {len(inventory)} inventory records")

    # Centralized join
    print("\nRunning centralized join...")
    t0 = time.perf_counter()
    expected = centralized_join(parts, inventory)
    central_time = (time.perf_counter() - t0) * 1000
    print(f"  Result: {len(expected)} joined records ({central_time:.1f}ms)")

    # Distributed join
    print("\nRunning distributed join...")
    t0 = time.perf_counter()
    actual = distributed_join(parts, inventory, args.buckets)
    dist_time = (time.perf_counter() - t0) * 1000
    print(f"  Result: {len(actual)} joined records ({dist_time:.1f}ms)")

    # Compare
    if actual == expected:
        print(f"\n[OK] VERIFIED: Distributed join == Centralized join ({len(actual)} records)")
    else:
        missing = expected - actual
        extra = actual - expected
        print(f"\n[FAIL] MISMATCH!")
        print(f"  Missing: {len(missing)} records")
        print(f"  Extra:   {len(extra)} records")
        sys.exit(1)


if __name__ == "__main__":
    main()
