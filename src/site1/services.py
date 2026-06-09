"""Site 1: Parts — Business logic for hashing and partitioning.

Handles the core logic of Phase 1 (PARTITION) for the Parts relation:
1. Load all parts records from the local MySQL database
2. Apply h₁(part_id) % N to assign each record to a bucket
3. Return the bucketed records for shipping to the Coordinator

Theory Reference: Özsu & Valduriez, Ch. 2 — Hash Partitioning
"Partition the data to dictate where it is located."
"""

import logging
from collections import defaultdict

from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession

from src.common.hash_utils import h1_partition
from src.common.models import Part

logger = logging.getLogger(__name__)


# Global partition cache to avoid re-partitioning the database for every single bucket fetch.
# Maps num_buckets -> {bucket_id -> list of records}
_partition_cache = {}


class PartitionService:
    """Service for partitioning Parts data into hash buckets.

    Each instance is bound to a database session and can
    partition the full Parts relation or retrieve specific buckets.
    """

    def __init__(self, session: AsyncSession) -> None:
        self.session = session
        self._cache: dict[int, dict[int, list[Part]]] | None = None

    async def _load_all_parts(self) -> list[Part]:
        """Load all parts from the database."""
        result = await self.session.execute(select(Part))
        return list(result.scalars().all())

    async def partition_all(
        self, num_buckets: int
    ) -> dict[int, list[Part]]:
        """Partition all parts into N buckets using h₁.

        Phase 1 of Partitioned Hash Join:
        For each record r in Parts:
            bucket_id = h₁(r.part_id) % N
            buckets[bucket_id].append(r)

        Args:
            num_buckets: Number of hash buckets (N).

        Returns:
            Dictionary mapping bucket_id -> list of Part records.
        """
        parts = await self._load_all_parts()
        buckets: dict[int, list[Part]] = defaultdict(list)

        for part in parts:
            bucket_id = h1_partition(part.part_id, num_buckets)
            buckets[bucket_id].append(part)

        # Ensure all bucket IDs exist (even if empty)
        result = {i: buckets.get(i, []) for i in range(num_buckets)}

        # Update cache
        global _partition_cache
        _partition_cache[num_buckets] = result

        logger.info(
            f"Partitioned {len(parts)} parts into {num_buckets} buckets: "
            f"{[len(result[i]) for i in range(num_buckets)]}"
        )

        return result

    async def get_bucket_records(
        self, bucket_id: int, num_buckets: int
    ) -> list[Part]:
        """Get all parts records assigned to a specific bucket.

        Loads all parts, partitions them, and returns only the
        records in the requested bucket. In a production system,
        this would be optimized with materialized buckets.

        Args:
            bucket_id: The bucket index to retrieve.
            num_buckets: Total number of buckets.

        Returns:
            List of Part records in the requested bucket.
        """
        global _partition_cache
        if num_buckets in _partition_cache:
            return _partition_cache[num_buckets].get(bucket_id, [])

        all_buckets = await self.partition_all(num_buckets)
        return all_buckets.get(bucket_id, [])
