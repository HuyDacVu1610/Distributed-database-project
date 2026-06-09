"""Unit tests for hash functions h₁ (partition) and h₂ (probe).

Verifies:
1. h₁ is deterministic — same key always maps to same bucket
2. h₁ is consistent — cross-process safe (SHA-256 based)
3. h₂ differs from h₁ — no degenerate clustering inside buckets
4. Bucket distribution is reasonably uniform for sequential keys
5. Skew metrics are computed correctly
"""

import pytest

from src.common.hash_utils import (
    compute_bucket_distribution,
    compute_skew_metrics,
    h1_partition,
    h2_probe,
)


class TestH1Partition:
    """Tests for h₁ — the partition hash function."""

    def test_deterministic(self) -> None:
        """h₁ must return the same bucket for the same key, every time."""
        for key in [1, 42, 100, 9999, 0, -1]:
            assert h1_partition(key, 8) == h1_partition(key, 8)

    def test_range(self) -> None:
        """h₁ result must be in [0, num_buckets)."""
        for num_buckets in [2, 4, 8, 16, 32]:
            for key in range(100):
                result = h1_partition(key, num_buckets)
                assert 0 <= result < num_buckets, f"h1({key}, {num_buckets}) = {result}"

    def test_different_keys_can_differ(self) -> None:
        """Different keys should map to different buckets (at least some)."""
        buckets = {h1_partition(key, 8) for key in range(100)}
        # With 100 keys and 8 buckets, we should hit most buckets
        assert len(buckets) >= 6, f"Only {len(buckets)} unique buckets for 100 keys"

    def test_invalid_num_buckets(self) -> None:
        """h₁ must raise ValueError for non-positive num_buckets."""
        with pytest.raises(ValueError):
            h1_partition(42, 0)
        with pytest.raises(ValueError):
            h1_partition(42, -1)

    def test_consistent_across_calls(self) -> None:
        """h₁ must produce identical results in separate calls (no randomization).
        
        This is critical: Python's built-in hash() is randomized per-process
        (PYTHONHASHSEED), but h₁ uses SHA-256 which is deterministic.
        """
        results_run1 = [h1_partition(k, 8) for k in range(50)]
        results_run2 = [h1_partition(k, 8) for k in range(50)]
        assert results_run1 == results_run2

    def test_same_key_same_bucket_across_sites(self) -> None:
        """Simulate Site 1 and Site 2 both hashing the same part_ids.
        
        Theory: Both sites MUST use the same h₁ to guarantee matching
        records land in corresponding bucket pairs.
        """
        part_ids = [1, 5, 10, 42, 100, 999, 5000, 9999]
        num_buckets = 8

        # "Site 1" hashes
        site1_buckets = {pid: h1_partition(pid, num_buckets) for pid in part_ids}
        # "Site 2" hashes (same function, same keys)
        site2_buckets = {pid: h1_partition(pid, num_buckets) for pid in part_ids}

        assert site1_buckets == site2_buckets


class TestH2Probe:
    """Tests for h₂ — the probe hash function."""

    def test_deterministic(self) -> None:
        """h₂ must return the same slot for the same key, every time."""
        for key in [1, 42, 100, 9999]:
            assert h2_probe(key, 64) == h2_probe(key, 64)

    def test_range(self) -> None:
        """h₂ result must be in [0, table_size)."""
        for table_size in [16, 32, 64, 128]:
            for key in range(100):
                result = h2_probe(key, table_size)
                assert 0 <= result < table_size

    def test_invalid_table_size(self) -> None:
        """h₂ must raise ValueError for non-positive table_size."""
        with pytest.raises(ValueError):
            h2_probe(42, 0)

    def test_differs_from_h1(self) -> None:
        """h₂ must produce a different distribution than h₁.
        
        Theory: Using the same hash for partition and probe would
        degenerate the in-bucket hash table since all records in
        a bucket share the same h₁ value.
        """
        keys = list(range(100))
        h1_values = [h1_partition(k, 64) for k in keys]
        h2_values = [h2_probe(k, 64) for k in keys]
        # The distributions should differ significantly
        assert h1_values != h2_values, "h₂ must produce different results than h₁"

    def test_distribution_within_bucket(self) -> None:
        """Keys that share the same h₁ bucket should spread across h₂ slots.
        
        This is the KEY property: records grouped by h₁ into one bucket
        must be distributed by h₂ in the probe hash table.
        """
        # Find keys that all hash to the same h₁ bucket
        target_bucket = 3
        num_buckets = 8
        same_bucket_keys = [
            k for k in range(1000) if h1_partition(k, num_buckets) == target_bucket
        ]
        assert len(same_bucket_keys) > 10, "Need enough keys in the same bucket"

        # These keys should spread across many h₂ slots
        h2_slots = {h2_probe(k, 64) for k in same_bucket_keys}
        # Should hit at least 30% of slots (20 out of 64)
        assert len(h2_slots) >= 20, (
            f"h₂ only produced {len(h2_slots)} unique slots for "
            f"{len(same_bucket_keys)} keys in the same h₁ bucket — clustering detected"
        )


class TestBucketDistribution:
    """Tests for bucket distribution analysis."""

    def test_sequential_keys_reasonable_distribution(self) -> None:
        """Sequential keys should produce a reasonably uniform distribution."""
        keys = list(range(1000))
        dist = compute_bucket_distribution(keys, 8)

        assert len(dist) == 8
        assert sum(dist.values()) == 1000

        # Each bucket should have roughly 125 records (1000/8)
        for count in dist.values():
            assert 50 < count < 250, f"Bucket has {count} records — too skewed for sequential keys"

    def test_empty_keys(self) -> None:
        """Empty key list should produce all-zero distribution."""
        dist = compute_bucket_distribution([], 4)
        assert all(v == 0 for v in dist.values())


class TestSkewMetrics:
    """Tests for skew metrics computation."""

    def test_uniform_distribution(self) -> None:
        """Perfectly uniform distribution should have max_ratio ≈ 1.0."""
        dist = {0: 100, 1: 100, 2: 100, 3: 100}
        metrics = compute_skew_metrics(dist)

        assert metrics["mean"] == 100.0
        assert metrics["max_ratio"] == 1.0
        assert metrics["is_skewed"] is False

    def test_skewed_distribution(self) -> None:
        """10x skewed distribution should be detected."""
        dist = {0: 1000, 1: 100, 2: 100, 3: 100}
        metrics = compute_skew_metrics(dist)

        assert metrics["max"] == 1000
        assert metrics["min"] == 100
        assert metrics["max_ratio"] > 2.0
        assert metrics["is_skewed"] is True

    def test_extreme_skew_10x(self) -> None:
        """Simulate the exact 10x skew scenario from the project spec."""
        # Average bucket = 100, one bucket = 1000 (10x)
        avg = 100
        dist = {i: avg for i in range(8)}
        dist[3] = avg * 10  # Bucket 3 is 10x larger

        metrics = compute_skew_metrics(dist)
        assert metrics["max_ratio"] >= 4.0  # Will be ~10x/avg_with_outlier
        assert metrics["is_skewed"] is True

    def test_empty_distribution(self) -> None:
        """Empty distribution should return safe defaults."""
        metrics = compute_skew_metrics({})
        assert metrics["max_ratio"] == 0.0
        assert metrics["is_skewed"] is False
