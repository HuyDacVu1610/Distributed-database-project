import logging
from collections import defaultdict

from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession

from src.common.hash_utils import h1_partition
from src.common.models import Inventory

logger = logging.getLogger(__name__)


# Global partition cache to avoid re-partitioning the database for every single bucket fetch.
# Maps num_buckets -> {bucket_id -> list of records}
_partition_cache = {}


class PartitionService:
    """Service for partitioning Inventory data into hash buckets.

    Uses the SAME h₁ function as Site 1's PartitionService.
    This guarantees that records with matching part_id values
    end up in corresponding bucket pairs across both sites.
    """

    def __init__(self, session: AsyncSession) -> None:
        self.session = session

    async def _load_all_inventory(self) -> list[Inventory]:
        """Load all inventory records from the database."""
        result = await self.session.execute(select(Inventory))
        return list(result.scalars().all())

    async def partition_all(
        self, num_buckets: int
    ) -> dict[int, list[Inventory]]:
        """Partition all inventory into N buckets using h₁.

        Phase 1 of Partitioned Hash Join:
        For each record r in Inventory:
            bucket_id = h₁(r.part_id) % N
            buckets[bucket_id].append(r)

        IMPORTANT: h₁ here is IDENTICAL to Site 1's h₁.
        This ensures that Parts.part_id=42 and Inventory.part_id=42
        both land in the same bucket number.

        Args:
            num_buckets: Number of hash buckets (N).

        Returns:
            Dictionary mapping bucket_id -> list of Inventory records.
        """
        inventory = await self._load_all_inventory()
        buckets: dict[int, list[Inventory]] = defaultdict(list)

        for item in inventory:
            bucket_id = h1_partition(item.part_id, num_buckets)
            buckets[bucket_id].append(item)

        result = {i: buckets.get(i, []) for i in range(num_buckets)}

        # Update cache
        global _partition_cache
        _partition_cache[num_buckets] = result

        logger.info(
            f"Partitioned {len(inventory)} inventory records into {num_buckets} buckets: "
            f"{[len(result[i]) for i in range(num_buckets)]}"
        )

        return result

    async def get_bucket_records(
        self, bucket_id: int, num_buckets: int
    ) -> list[Inventory]:
        """Get all inventory records assigned to a specific bucket."""
        global _partition_cache
        if num_buckets in _partition_cache:
            return _partition_cache[num_buckets].get(bucket_id, [])

        all_buckets = await self.partition_all(num_buckets)
        return all_buckets.get(bucket_id, [])
