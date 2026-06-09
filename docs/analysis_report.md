# Analysis Report: Hash Skew Impact on Distributed Hash Join Performance

## 1. Introduction

This report analyzes the performance impact of **Hash Skew** on the Partitioned Hash Join (Grace Hash Join) algorithm, using empirical data from our distributed prototype system.

**Research Question**: How does data skew affect the performance of parallel distributed hash joins, and how does the theoretical prediction compare with actual measurements?

**Theory Foundation**: Özsu & Valduriez, "Principles of Distributed Database Systems"
- Ch. 2: Distribution Design — "Hash partitioning: use a hash function on some attribute of the relation to determine placement" (pp. 58-62)
- Ch. 4: Query Processing — "The cost of processing a query includes CPU cost, I/O cost, and communication cost" (pp. 175-180)

## 2. Experimental Setup

### System Configuration
- **Sites**: 3 Docker containers (Site 1: Parts, Site 2: Inventory, Coordinator)
- **Database**: MySQL 8.0 per site
- **Join Algorithm**: Grace Hash Join with dual hash functions
  - h₁: SHA-256 based partition hash
  - h₂: MD5 based probe hash
- **Parallel Execution**: Python ProcessPoolExecutor

### Dataset
| Relation | Records | Join Column |
|----------|---------|-------------|
| Parts | 10,000 | part_id |
| Inventory | 50,000 | part_id |

### Distributions Tested
| Type | Description | Expected Skew |
|------|-------------|---------------|
| Uniform | Equal probability for all part_ids | None (~1.0x) |
| Zipf (s=2.0) | Power-law: P(k) = 1/k^2 | Severe (part_id=1 gets 60.7%) |

### Configurations
- Bucket counts: N = 4, 8, 16, 32
- Execution modes: Sequential, Parallel

## 3. Results

### 3.1 Bucket Size Distribution

**Uniform Distribution (N=8)**:
All buckets contain approximately 7,500 records each (10K/8 parts + 50K/8 inventory). The max/min ratio is 1.1x — essentially perfect balance.

**Zipf Distribution (N=8)**:
Bucket 2 contains 33,383 records (1,240 parts + 32,143 inventory), while the average bucket has only 7,500. This gives a **skew ratio of 4.5x**.

**Key Finding**: With Zipf distribution and N=32, the skew ratio reaches **16.4x** — Bucket 18 alone holds 30,695 records while the average bucket has only 1,875.

### 3.2 Processing Time per Bucket

| Distribution | N | Slowest Bucket | Slowest Time | Fastest Time | Ratio |
|---|---|---|---|---|---|
| Uniform | 8 | B0 | 17.1ms | 14.6ms | 1.2x |
| Zipf | 8 | B2 | 55.0ms (seq) / 101.5ms (par) | 2.3ms | **24x - 44x** |
| Zipf | 32 | B18 | 55.8ms (seq) / 65.0ms (par) | 0.5ms | **112x - 130x** |

**Theory Confirmation**: The processing time per bucket is roughly proportional to the bucket size, confirming the O(n) complexity of the Grace Hash Join's build/probe phase.

### 3.3 Total Join Time: Uniform vs Zipf

| N | Uniform (seq) | Zipf (seq) | Slowdown |
|---|---|---|---|
| 4 | 234.1ms | 223.5ms | 0.95x |
| 8 | 260.8ms | 223.6ms | 0.86x |
| 16 | 263.4ms | 216.0ms | 0.82x |
| 32 | 278.4ms | 275.4ms | 0.99x |

**Interesting Finding**: In sequential mode, Zipf is actually *comparable* to Uniform in total time, because the total amount of work (number of hash operations and comparisons) is similar. The skew bottleneck manifests primarily in **parallel** execution.

### 3.4 Parallel Processing Impact

**Amdahl's Law Observation**: In parallel mode with Zipf skew:
- Total time is dominated by the slowest bucket
- With N=8 Zipf, Bucket 2 takes 101.5ms while all other buckets finish in <20ms
- The other 7 workers are idle waiting for Bucket 2

This confirms Özsu & Valduriez's observation about the cost model:
> "The response time is the elapsed time from the start to the completion of the query. In parallel systems, response time = max(time at each processor)." (Ch. 4)

### 3.5 Skew Escalation with Increasing N

| N | Skew Ratio (Zipf) | Bottleneck Bucket Size |
|---|---|---|
| 4 | 2.3x | 35,119 |
| 8 | 4.5x | 33,383 |
| 16 | 8.3x | 31,039 |
| 32 | 16.4x | 30,695 |

**Key Insight**: As N increases, the skew ratio grows *linearly* while the bottleneck bucket size barely decreases. This is because:
- The "hot" part_ids always land in the same bucket regardless of N
- Increasing N splits the *non-hot* records into more buckets, making the relative difference worse
- This is the fundamental limitation of hash partitioning with skewed data

## 4. Why Dual Hash Functions (h₁ + h₂)?

### Theoretical Justification

The Grace Hash Join requires two **independent** hash functions:

**h₁ (Partition Hash)**: Assigns each record to one of N buckets.
- All records with the same part_id go to the same bucket
- SHA-256 based — deterministic across all sites and processes

**h₂ (Probe Hash)**: Distributes records within each bucket's in-memory hash table.
- If h₂ = h₁, all records in bucket b share the same h₁ value
- They would ALL map to the same h₂ slot → O(n²) degenerate case
- Using MD5 (different algorithm family) → independent distribution → O(1) average lookup

### Empirical Verification

Our test `test_distribution_within_bucket` confirms: records sharing the same h₁ bucket spread across 20+ out of 64 h₂ slots, confirming independent distribution.

## 5. Cost Model Analysis

Following Özsu & Valduriez's cost model (Ch. 4):

**Total Cost = CPU_cost + I/O_cost + Communication_cost**

In our prototype:
- **CPU_cost**: Dominated by hashing (h₁ partitioning + h₂ build/probe)
- **I/O_cost**: Database reads from MySQL (measured in partition_time)
- **Communication_cost**: HTTP transfer of buckets between sites (measured in ship_time)

### Cost Breakdown (N=8, Uniform)
| Phase | Time | Cost Type |
|---|---|---|
| PARTITION | ~60ms | CPU (hashing) + I/O (DB read) |
| SHIP | ~300ms | Communication (HTTP transfer) |
| JOIN | ~260ms | CPU (hash table build/probe) |
| MERGE | <1ms | CPU (concatenation) |

**Communication dominates** — confirming the theory that in distributed systems, network transfer is the most expensive component.

## 6. Conclusions

1. **Hash Skew is a real bottleneck**: Zipf distribution with N=8 creates a 4.5x skew ratio, with one bucket containing 43% of all records.

2. **Parallel processing amplifies skew impact**: While sequential total time is similar for uniform and skewed data, parallel execution is limited by the slowest bucket (Amdahl's Law).

3. **Increasing N worsens skew ratio**: Counter-intuitively, more buckets makes the problem worse because hot keys remain concentrated while cold keys spread out.

4. **Dual hash functions are essential**: h₂ != h₁ prevents degenerate O(n²) behavior inside buckets, maintaining O(n) join complexity.

5. **Communication cost dominates**: In our distributed prototype, bucket shipping (HTTP) accounts for the largest fraction of total time, confirming the distributed systems cost model.

## 7. References

1. Özsu, M.T. & Valduriez, P. "Principles of Distributed Database Systems", 4th Edition
   - Ch. 1: Introduction — Distributed Database Architecture
   - Ch. 2: Distributed Database Design — Hash Partitioning (pp. 58-62)
   - Ch. 4: Query Processing — Join Algorithms, Cost Models (pp. 175-200)
   - Ch. 4: Parallel Processing — Response Time Model

2. Kitsuregawa, M., Tanaka, H., & Moto-oka, T. "Application of Hash to Data Base Machine and Its Architecture", 1983 — Original Grace Hash Join paper

3. DeWitt, D. & Gray, J. "Parallel Database Systems: The Future of High Performance Database Systems", 1992 — Analysis of parallel join performance and skew
