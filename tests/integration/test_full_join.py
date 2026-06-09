import csv
from pathlib import Path

import pytest

from src.common.hash_utils import h1_partition, compute_bucket_distribution, compute_skew_metrics
from src.coordinator.join_engine import join_all_buckets_sequential


DATA_DIR = Path(__file__).parent.parent.parent / "data"


def _load_csv(filepath: Path) -> list[dict]:
    if not filepath.exists():
        pytest.skip(f"{filepath} not found — run generate_data.py first")
    with open(filepath, "r", encoding="utf-8") as f:
        return list(csv.DictReader(f))


def _normalize(parts: list[dict], inventory: list[dict]) -> None:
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


def _centralized_join(parts: list[dict], inventory: list[dict]) -> set[tuple]:
    """Ground truth: nested-loop join."""
    result = set()
    parts_by_id: dict[int, list[dict]] = {}
    for p in parts:
        parts_by_id.setdefault(p["part_id"], []).append(p)
    for inv in inventory:
        for p in parts_by_id.get(inv["part_id"], []):
            result.add((p["part_id"], inv["inventory_id"]))
    return result


def _partition(records: list[dict], num_buckets: int) -> dict[int, list[dict]]:
    buckets: dict[int, list[dict]] = {i: [] for i in range(num_buckets)}
    for r in records:
        bid = h1_partition(r["part_id"], num_buckets)
        buckets[bid].append(r)
    return buckets


class TestFullJoinPipeline:
    """End-to-end join correctness using generated CSV data."""

    def test_uniform_join_correctness(self) -> None:
        """Distributed join with uniform data must match centralized join."""
        parts = _load_csv(DATA_DIR / "parts.csv")
        inventory = _load_csv(DATA_DIR / "inventory.csv")
        _normalize(parts, inventory)

        expected = _centralized_join(parts, inventory)

        parts_b = _partition(parts, 8)
        inv_b = _partition(inventory, 8)
        _, joined = join_all_buckets_sequential(parts_b, inv_b)
        actual = {(r["part_id"], r["inventory_id"]) for r in joined}

        assert actual == expected, f"Mismatch: {len(actual)} vs {len(expected)}"

    def test_join_with_different_bucket_counts(self) -> None:
        """Join correctness must hold for any N."""
        parts = _load_csv(DATA_DIR / "parts.csv")
        inventory = _load_csv(DATA_DIR / "inventory.csv")
        _normalize(parts, inventory)

        expected = _centralized_join(parts, inventory)

        for n in [4, 16]:
            parts_b = _partition(parts, n)
            inv_b = _partition(inventory, n)
            _, joined = join_all_buckets_sequential(parts_b, inv_b)
            actual = {(r["part_id"], r["inventory_id"]) for r in joined}
            assert actual == expected, f"N={n}: {len(actual)} vs {len(expected)}"


class TestSkewScenario:
    """Verify skew detection with skewed data."""

    def test_zipf_skew_detected(self) -> None:
        """Zipf distribution should produce detectable skew."""
        zipf_dir = DATA_DIR / "skewed" / "zipf_f2.0"
        inventory = _load_csv(zipf_dir / "inventory.csv")
        _normalize([], inventory)

        keys = [inv["part_id"] for inv in inventory]
        dist = compute_bucket_distribution(keys, 8)
        metrics = compute_skew_metrics(dist)

        assert metrics["is_skewed"] is True
        assert metrics["max_ratio"] > 2.0

    def test_zipf_slowest_bucket_is_largest(self) -> None:
        """The slowest bucket to join should be the largest one."""
        zipf_dir = DATA_DIR / "skewed" / "zipf_f2.0"
        parts = _load_csv(zipf_dir / "parts.csv")
        inventory = _load_csv(zipf_dir / "inventory.csv")
        _normalize(parts, inventory)

        parts_b = _partition(parts, 8)
        inv_b = _partition(inventory, 8)
        results, _ = join_all_buckets_sequential(parts_b, inv_b)

        largest = max(results, key=lambda r: r.parts_count + r.inventory_count)
        slowest = max(results, key=lambda r: r.elapsed_ms)
        assert largest.bucket_id == slowest.bucket_id
