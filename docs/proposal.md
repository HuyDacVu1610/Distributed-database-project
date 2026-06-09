# Distributed Database Project Proposal

## 1. Project Identity

| Field | Details |
|-------|---------|
| **Project Title** | Distributed Hash Join Prototype: Inventory-Warehouse System |
| **Course** | Distributed Database Systems |
| **Team** | Individual Project |
| **Technology** | Python 3.12, FastAPI, MySQL 8.0, Docker |

## 2. Objective & Problem Statement

### Objective
Build a prototype distributed database system that implements the **Partitioned Hash Join (Grace Hash Join)** algorithm to demonstrate how distributed query processing works in practice, and analyze the impact of **Hash Skew** on parallel processing performance.

### Problem Statement
In distributed databases, joining two relations stored at different sites is one of the most expensive operations. The **Hash Join** algorithm is widely used for its efficiency, but its performance can degrade significantly when the hash function produces an **uneven distribution (skew)** — causing some processing nodes to become bottlenecks.

This project:
1. Implements a working distributed hash join with dual hash functions (h₁ + h₂)
2. Demonstrates the 4-phase pipeline: PARTITION → SHIP → JOIN → MERGE
3. Quantifies the performance impact of hash skew using controlled experiments
4. Provides a real-time visualization dashboard for educational purposes

### Theory Foundation
Based on **Özsu & Valduriez**, "Principles of Distributed Database Systems":
- Ch. 2: Distribution Design — Hash Partitioning
- Ch. 4: Distributed Query Processing — Grace Hash Join
- Cost model: Total Cost = CPU + I/O + Communication

## 3. Dataset Specification

| Relation | Site | Records | Schema |
|----------|------|---------|--------|
| **Parts** | Site 1 | 10,000 | part_id (PK), part_name, supplier_id, category, price, weight |
| **Inventory** | Site 2 | 50,000 | inventory_id (PK), part_id (FK), warehouse_id, quantity, location |

**Join column**: `part_id` (Parts.part_id = Inventory.part_id)

### Distribution Profiles
- **Uniform**: Even distribution (baseline)
- **Zipf** (factor 2.0): Natural power-law skew — part_id=1 referenced in 60.7% of inventory
- **Hotspot** (10x): Artificial skew — one part_id gets 10x more inventory records

## 4. System Architecture

3-site distributed system deployed as Docker containers:

- **Site 1 (Port 8001)**: Stores Parts relation, partitions using h₁
- **Site 2 (Port 8002)**: Stores Inventory relation, partitions using h₁
- **Coordinator (Port 8000)**: Orchestrates pipeline, joins with h₂, serves dashboard

Communication: Async HTTP/REST between sites.

### Hash Functions
| Function | Algorithm | Purpose |
|----------|-----------|---------|
| h₁ | SHA-256 based | Partition records into N buckets (deterministic, cross-process) |
| h₂ | MD5 based | Build/probe hash table within each bucket (avoids h₁ clustering) |

## 5. Tech Stack & Implementation Plan

| Component | Technology |
|-----------|-----------|
| Backend | Python 3.12, FastAPI, SQLAlchemy |
| Database | MySQL 8.0 (one instance per site) |
| Parallel Processing | multiprocessing.ProcessPoolExecutor |
| Dashboard | HTML/CSS/JS with WebSocket |
| Deployment | Docker Compose (6 containers) |
| Testing | pytest (29+ unit tests) |
| Analysis | matplotlib, numpy |

## 6. Success Metrics & Analysis

### Correctness Metric
- Distributed join result == Centralized join result (verified by `verify_join.py`)
- Both produce exactly 50,000 joined records for uniform distribution

### Performance Metrics
- Per-phase timing (partition, ship, join, merge)
- Per-bucket processing time
- Skew ratio (max_bucket_size / avg_bucket_size)
- Sequential vs parallel speedup

### Expected Findings
1. Uniform distribution: roughly equal bucket sizes, balanced processing
2. Zipf distribution: Bucket 2 has 4.5x the average (N=8), becomes the bottleneck
3. Higher N with skew = worse skew ratio (N=32 Zipf → 16.4x skew)
4. Parallel processing limited by the slowest (largest) bucket (Amdahl's law)

## 7. Project Milestones

| Phase | Deliverable | Status |
|-------|-------------|--------|
| Foundation | Project scaffold, Docker, common modules | Done |
| Core Sites | Site 1 + Site 2 with partition endpoints | Done |
| Coordinator | Join engine, pipeline orchestration | Done |
| Dashboard | Real-time progress visualization | Done |
| Analysis | Benchmark, charts, skew analysis | Done |
| Documentation | Proposal, design doc, analysis report | Done |
