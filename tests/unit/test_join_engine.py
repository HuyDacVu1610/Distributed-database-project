import pytest

from src.common.hash_utils import h1_partition
from src.coordinator.join_engine import (
    join_all_buckets_parallel,
    join_all_buckets_sequential,
    join_single_bucket,
)


def _make_parts(ids: list[int]) -> list[dict]:
    """Create minimal Parts records for testing."""
    return [
        {"part_id": pid, "part_name": f"Part-{pid}", "supplier_id": 101,
         "category": "Test", "price": 10.0, "weight": 1.0}
        for pid in ids
    ]


def _make_inventory(entries: list[tuple[int, int]]) -> list[dict]:
    """Create minimal Inventory records for testing. entries = [(inv_id, part_id), ...]"""
    return [
        {"inventory_id": inv_id, "part_id": pid, "warehouse_id": 1,
         "quantity": 100, "location": "A-1"}
        for inv_id, pid in entries
    ]


def _centralized_join(parts: list[dict], inventory: list[dict]) -> set[tuple]:
    """Naive centralized join for correctness comparison."""
    result = set()
    for p in parts:
        for inv in inventory:
            if p["part_id"] == inv["part_id"]:
                result.add((p["part_id"], inv["inventory_id"]))
    return result


def _partition_into_buckets(
    records: list[dict], num_buckets: int, key: str = "part_id"
) -> dict[int, list[dict]]:
    """Partition records into buckets using h₁ (same as sites do)."""
    buckets: dict[int, list[dict]] = {i: [] for i in range(num_buckets)}
    for r in records:
        bid = h1_partition(r[key], num_buckets)
        buckets[bid].append(r)
    return buckets


class TestJoinSingleBucket:
    """Tests for join_single_bucket (one bucket pair)."""

    def test_basic_join(self) -> None:
        """Two matching records should produce one joined result."""
        parts = _make_parts([1])
        inventory = _make_inventory([(1, 1)])

        result = join_single_bucket(parts, inventory, bucket_id=0)

        assert result.joined_count == 1
        assert result.parts_count == 1
        assert result.inventory_count == 1

    def test_multiple_matches(self) -> None:
        """One part with multiple inventory records should produce multiple joins."""
        parts = _make_parts([1])
        inventory = _make_inventory([(1, 1), (2, 1), (3, 1)])

        result = join_single_bucket(parts, inventory, bucket_id=0)
        assert result.joined_count == 3

    def test_no_matches(self) -> None:
        """Non-matching part_ids should produce zero joins."""
        parts = _make_parts([1, 2])
        inventory = _make_inventory([(1, 99), (2, 100)])

        result = join_single_bucket(parts, inventory, bucket_id=0)
        assert result.joined_count == 0

    def test_empty_parts(self) -> None:
        """Empty parts bucket should produce zero joins."""
        result = join_single_bucket([], _make_inventory([(1, 1)]), bucket_id=0)
        assert result.joined_count == 0
        assert result.parts_count == 0

    def test_empty_inventory(self) -> None:
        """Empty inventory bucket should produce zero joins."""
        result = join_single_bucket(_make_parts([1]), [], bucket_id=0)
        assert result.joined_count == 0
        assert result.inventory_count == 0

    def test_both_empty(self) -> None:
        """Two empty buckets should produce zero joins."""
        result = join_single_bucket([], [], bucket_id=0)
        assert result.joined_count == 0

    def test_skew_detection(self) -> None:
        """Large bucket should be flagged as skewed."""
        parts = _make_parts(list(range(1, 101)))  # 100 parts
        inventory = _make_inventory([(i, i % 100 + 1) for i in range(1, 201)])  # 200 inv

        result = join_single_bucket(parts, inventory, bucket_id=0, avg_bucket_size=30.0)
        assert result.is_skewed is True
        assert result.skew_ratio > 2.0

    def test_timing_recorded(self) -> None:
        """Join should record execution time."""
        parts = _make_parts([1])
        inventory = _make_inventory([(1, 1)])

        result = join_single_bucket(parts, inventory, bucket_id=0)
        assert result.elapsed_ms >= 0


class TestDistributedJoinCorrectness:
    """Tests that distributed join matches centralized join — the core correctness guarantee."""

    def test_small_dataset(self) -> None:
        """Small dataset: distributed join == centralized join."""
        parts = _make_parts([1, 2, 3, 4, 5])
        inventory = _make_inventory([
            (1, 1), (2, 1), (3, 2), (4, 3), (5, 5), (6, 5), (7, 4),
        ])
        num_buckets = 4

        # Centralized join (ground truth)
        expected = _centralized_join(parts, inventory)

        # Distributed join
        parts_buckets = _partition_into_buckets(parts, num_buckets)
        inv_buckets = _partition_into_buckets(inventory, num_buckets)
        _, joined = join_all_buckets_sequential(parts_buckets, inv_buckets)

        actual = {(r["part_id"], r["inventory_id"]) for r in joined}
        assert actual == expected, f"Mismatch: expected {expected}, got {actual}"

    def test_medium_dataset(self) -> None:
        """Medium dataset (100 parts, 500 inventory): distributed == centralized."""
        parts = _make_parts(list(range(1, 101)))
        inventory = _make_inventory([
            (i, (i % 100) + 1) for i in range(1, 501)
        ])
        num_buckets = 8

        expected = _centralized_join(parts, inventory)

        parts_buckets = _partition_into_buckets(parts, num_buckets)
        inv_buckets = _partition_into_buckets(inventory, num_buckets)
        _, joined = join_all_buckets_sequential(parts_buckets, inv_buckets)

        actual = {(r["part_id"], r["inventory_id"]) for r in joined}
        assert actual == expected
        assert len(actual) == 500  # Each inventory record matches exactly one part

    def test_parallel_matches_sequential(self) -> None:
        """Parallel join must produce same results as sequential join."""
        parts = _make_parts(list(range(1, 51)))
        inventory = _make_inventory([(i, (i % 50) + 1) for i in range(1, 201)])
        num_buckets = 4

        parts_buckets = _partition_into_buckets(parts, num_buckets)
        inv_buckets = _partition_into_buckets(inventory, num_buckets)

        _, seq_joined = join_all_buckets_sequential(parts_buckets, inv_buckets)
        _, par_joined = join_all_buckets_parallel(parts_buckets, inv_buckets, max_workers=2)

        seq_set = {(r["part_id"], r["inventory_id"]) for r in seq_joined}
        par_set = {(r["part_id"], r["inventory_id"]) for r in par_joined}

        assert seq_set == par_set

    def test_no_matching_records(self) -> None:
        """Parts and inventory with no common part_ids should produce empty result."""
        parts = _make_parts([1, 2, 3])
        inventory = _make_inventory([(1, 101), (2, 102)])
        num_buckets = 4

        parts_buckets = _partition_into_buckets(parts, num_buckets)
        inv_buckets = _partition_into_buckets(inventory, num_buckets)
        _, joined = join_all_buckets_sequential(parts_buckets, inv_buckets)

        assert len(joined) == 0
