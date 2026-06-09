import hashlib
import struct


def h1_partition(key: int, num_buckets: int) -> int:
    if num_buckets <= 0:
        raise ValueError(f"num_buckets must be positive, got {num_buckets}")
    key_bytes = struct.pack(">q", key)  # Big-endian signed 64-bit int
    digest = hashlib.sha256(key_bytes).digest()
    # Take first 8 bytes as unsigned int for bucket assignment
    hash_value = int.from_bytes(digest[:8], byteorder="big", signed=False)
    return hash_value % num_buckets


def h2_probe(key: int, table_size: int) -> int:
    if table_size <= 0:
        raise ValueError(f"table_size must be positive, got {table_size}")

    key_bytes = struct.pack(">q", key)
    digest = hashlib.md5(key_bytes).digest()
    hash_value = int.from_bytes(digest[:8], byteorder="big", signed=False)
    return hash_value % table_size


def compute_bucket_distribution(
    keys: list[int], num_buckets: int
) -> dict[int, int]:
    distribution: dict[int, int] = {i: 0 for i in range(num_buckets)}
    for key in keys:
        bucket_id = h1_partition(key, num_buckets)
        distribution[bucket_id] += 1
    return distribution


def compute_skew_metrics(distribution: dict[int, int]) -> dict:
    counts = list(distribution.values())
    n = len(counts)
    if n == 0:
        return {"min": 0, "max": 0, "mean": 0.0, "std_dev": 0.0,
                "coeff_variation": 0.0, "max_ratio": 0.0, "is_skewed": False}

    total = sum(counts)
    mean = total / n
    variance = sum((c - mean) ** 2 for c in counts) / n
    std_dev = variance ** 0.5
    max_count = max(counts)
    min_count = min(counts)

    max_ratio = max_count / mean if mean > 0 else 0.0
    coeff_variation = std_dev / mean if mean > 0 else 0.0

    return {
        "min": min_count,
        "max": max_count,
        "mean": round(mean, 2),
        "std_dev": round(std_dev, 2),
        "coeff_variation": round(coeff_variation, 4),
        "max_ratio": round(max_ratio, 2),
        "is_skewed": max_ratio > 2.0,
    }
