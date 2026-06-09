# Design Document: Distributed Hash Join Prototype

## Page 1: System Architecture & Data Flow

### Architecture Overview

The system simulates a distributed database with 3 sites communicating via REST APIs. Each site runs as an independent Docker container with its own MySQL database instance.

```
Site 1 (Parts DB)          Site 2 (Inventory DB)
  port: 8001                 port: 8002
  MySQL: parts_db            MySQL: inventory_db
  Records: 10,000 Parts      Records: 50,000 Inventory
       │                          │
       │  1. PARTITION            │  1. PARTITION
       │  h₁(part_id) % N        │  h₁(part_id) % N
       │                          │
       └──── 2. SHIP ─────┬──────┘
                           │
                           ▼
             Coordinator (port: 8000)
             MySQL: coordinator_db
                           │
             3. JOIN (parallel)
             For each bucket b ∈ [0, N):
               BUILD: hash table from Parts[b] using h₂
               PROBE: scan Inventory[b], lookup h₂
               Emit matched records
                           │
             4. MERGE
             Combine all bucket results
                           │
                           ▼
             Dashboard (WebSocket)
             Real-time progress 0-100%
```

### Data Flow Detail

**Phase 1 (PARTITION)**: Both sites hash their records using h₁:
- `bucket_id = SHA256(part_id) % N` (deterministic across processes)
- Both sites MUST use identical h₁ — guaranteed by shared `hash_utils.py`

**Phase 2 (SHIP)**: Coordinator collects buckets via HTTP GET:
- Strategy: "Ship whole" (Özsu & Valduriez) — fewer messages, larger transfers
- Async parallel collection from both sites

**Phase 3 (JOIN)**: Coordinator joins each bucket pair using h₂:
- BUILD: `hash_table[MD5(part_id) % table_size] = part_record`
- PROBE: For each inventory record, lookup `hash_table[MD5(part_id) % table_size]`
- Parallel: `ProcessPoolExecutor` — N buckets processed concurrently

**Phase 4 (MERGE)**: Combine per-bucket results into final result set.

### Database Schema

| Parts (Site 1) | Inventory (Site 2) |
|---|---|
| part_id INT PK | inventory_id INT PK |
| part_name VARCHAR(100) | part_id INT FK (join col) |
| supplier_id INT | warehouse_id INT |
| category VARCHAR(50) | quantity INT |
| price FLOAT | location VARCHAR(100) |
| weight FLOAT | last_updated DATETIME |

---

## Page 2: Algorithm, Skew Analysis & Key Decisions

### Grace Hash Join Algorithm (Dual Hash)

```
PARTITION PHASE:
  For each site S ∈ {Site1, Site2}:
    For each record r ∈ S:
      b = h₁(r.part_id) % N       // SHA-256 based
      bucket[b].append(r)

JOIN PHASE (per bucket, parallel):
  For each b ∈ [0, N):
    // BUILD (smaller relation → hash table)
    table_size = |Parts[b]| × 2
    For each p ∈ Parts[b]:
      slot = h₂(p.part_id) % table_size  // MD5 based
      hash_table[slot].append(p)

    // PROBE (larger relation → scan)
    For each inv ∈ Inventory[b]:
      slot = h₂(inv.part_id) % table_size
      For each p ∈ hash_table[slot]:
        if p.part_id == inv.part_id:
          emit(p ⋈ inv)
```

### Why Two Hash Functions?

If h₂ = h₁, then ALL records in bucket b have the same h₁ value, so they would ALL hash to the same h₂ slot → hash table degenerates to O(n²). Using h₂ ≠ h₁ (different algorithm: MD5 vs SHA-256) distributes records across the hash table → O(n) per bucket.

### Hash Skew Analysis

**Skew** occurs when h₁ produces uneven bucket sizes. Impact:

| Distribution | Skew Ratio (N=8) | Bottleneck |
|---|---|---|
| Uniform | 1.1x | None — balanced |
| Zipf (2.0) | 4.5x | Bucket 2: 32,143 inv records |
| Zipf (2.0, N=32) | 16.4x | Bucket 18: 30,391 inv records |

**Amdahl's Law applies**: With N parallel workers, total time ≈ max(bucket_time), not avg(bucket_time). A 10x-skewed bucket makes the entire pipeline 10x slower than optimal.

### Key Design Decisions

| Decision | Choice | Alternative Considered | Rationale |
|---|---|---|---|
| Hash function | SHA-256 (h₁) | Python hash() | Deterministic across processes/containers |
| Probe hash | MD5 (h₂) | CRC32 | Different algorithm family, good distribution |
| Parallel join | ProcessPoolExecutor | asyncio | True parallelism (bypasses GIL) |
| Communication | Async HTTP (httpx) | gRPC, message queues | Simple, debuggable, aligns with REST |
| Progress tracking | WebSocket push | Polling | Real-time with low overhead |
| Dataset size | 10K + 50K | Larger/smaller | Enough to show skew, fast enough for demo |

### Theory References

1. Özsu & Valduriez, Ch. 1 — Distributed DB Architecture (3 sites, network communication)
2. Özsu & Valduriez, Ch. 2 — Hash Partitioning ("partition data to dictate where it is located")
3. Özsu & Valduriez, Ch. 4 — Total Cost = CPU + I/O + Communication
4. Grace Hash Join — Dual hashing prevents degenerate bucket-internal collisions
5. Amdahl's Law — Parallel speedup limited by the sequential fraction (skewed bucket)
