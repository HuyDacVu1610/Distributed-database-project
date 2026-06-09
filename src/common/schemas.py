from enum import Enum

from pydantic import BaseModel, Field


# ============================================================
# Record schemas
# ============================================================

class PartRecord(BaseModel):
    """A single Parts record for API serialization."""
    part_id: int
    part_name: str
    supplier_id: int
    category: str
    price: float
    weight: float | None = None
    created_at: str | None = None


class InventoryRecord(BaseModel):
    """A single Inventory record for API serialization."""
    inventory_id: int
    part_id: int
    warehouse_id: int
    quantity: int
    location: str | None = None
    last_updated: str | None = None


class JoinedRecord(BaseModel):
    """Result of joining a Part with an Inventory record on part_id."""
    part_id: int
    part_name: str
    supplier_id: int
    category: str
    price: float
    weight: float | None = None
    inventory_id: int
    warehouse_id: int
    quantity: int
    location: str | None = None


# ============================================================
# Bucket shipping schemas
# ============================================================

class BucketPayload(BaseModel):
    """Payload for shipping a bucket from a site to the Coordinator.

    Theory: Özsu & Valduriez, Ch. 4 — "Ship whole: Larger data transfer,
    Smaller number of messages. Better if relations are small."
    """
    bucket_id: int
    source_site: str = Field(..., description="Site that produced this bucket (site1 or site2)")
    relation: str = Field(..., description="Relation name: 'parts' or 'inventory'")
    records: list[dict]
    record_count: int
    hash_function: str = Field(default="h1_sha256", description="Hash function used for partitioning")
    num_buckets: int = Field(..., description="Total number of buckets (N)")


class BucketMetadata(BaseModel):
    """Metadata about a single bucket (without the actual records)."""
    bucket_id: int
    record_count: int
    size_bytes: int = 0


# ============================================================
# Partition & Join result schemas
# ============================================================

class PartitionResult(BaseModel):
    """Result of partitioning a relation into N buckets using h₁."""
    site: str
    relation: str
    num_buckets: int
    total_records: int
    buckets: list[BucketMetadata]
    elapsed_ms: float


class BucketJoinResult(BaseModel):
    """Result of joining one pair of corresponding buckets."""
    bucket_id: int
    parts_count: int
    inventory_count: int
    joined_count: int
    elapsed_ms: float
    is_skewed: bool = False
    skew_ratio: float = 1.0


class JoinResult(BaseModel):
    """Full result of the distributed hash join pipeline."""
    total_records_joined: int
    total_time_ms: float
    phase_times: dict[str, float] = Field(
        default_factory=dict,
        description="Time in ms for each phase: partition, ship, join, merge"
    )
    bucket_results: list[BucketJoinResult]
    skew_report: "SkewReport"
    joined_records: list[JoinedRecord] = Field(default_factory=list)


class SkewReport(BaseModel):
    """Report on hash skew across buckets.

    Theory: Hash skew occurs when the hash function produces an uneven
    distribution, causing some buckets to be significantly larger.
    A max_ratio of 10.0 means the largest bucket has 10x the average
    number of records — this bucket becomes the processing bottleneck.
    """
    num_buckets: int
    min_bucket_size: int
    max_bucket_size: int
    avg_bucket_size: float
    std_dev: float
    coeff_variation: float
    max_ratio: float = Field(..., description="max_bucket_size / avg_bucket_size")
    is_skewed: bool = Field(..., description="True if max_ratio > 2.0")
    slowest_bucket_id: int = -1
    slowest_bucket_time_ms: float = 0.0


# ============================================================
# WebSocket progress event schemas
# ============================================================

class PipelinePhase(str, Enum):
    """The four phases of the Partitioned Hash Join pipeline."""
    PARTITION = "partition"
    SHIP = "ship"
    JOIN = "join"
    MERGE = "merge"


class ProgressEvent(BaseModel):
    """WebSocket event pushed to the dashboard during pipeline execution.

    Progress is normalized to 0–100% for each phase.
    """
    event: str = "progress"
    phase: PipelinePhase
    site: str | None = None
    bucket_id: int | None = None
    progress: float = Field(..., ge=0.0, le=100.0, description="Progress percentage 0–100")
    detail: dict = Field(default_factory=dict)


class CompleteEvent(BaseModel):
    """WebSocket event pushed when the pipeline finishes."""
    event: str = "complete"
    total_results: int
    total_time_ms: float
    skew_report: SkewReport


class ErrorEvent(BaseModel):
    """WebSocket event pushed when an error occurs."""
    event: str = "error"
    phase: PipelinePhase | None = None
    message: str
    detail: dict = Field(default_factory=dict)


# ============================================================
# API request schemas
# ============================================================

class TriggerJoinRequest(BaseModel):
    """Request body for POST /api/v1/trigger-join."""
    num_buckets: int = Field(default=8, ge=2, le=64, description="Number of hash buckets (N)")
    distribution: str = Field(
        default="uniform",
        description="Data distribution type: uniform, zipf, hotspot"
    )
    skew_factor: float = Field(
        default=1.0, ge=0.0,
        description="Skew factor for zipf/hotspot distribution"
    )
