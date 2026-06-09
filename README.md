# Distributed Hash Join Prototype — Inventory-Warehouse

A distributed database prototype implementing the **Partitioned Hash Join (Grace Hash Join)** algorithm with dual hash functions, simulating 3 database sites as Docker containers with a real-time web dashboard for pipeline visualization.

## Project Overview

This project demonstrates distributed query processing concepts from **Özsu & Valduriez** ("Principles of Distributed Database Systems"), specifically:

- **Hash Partitioning** — distributing data across sites using hash functions
- **Grace Hash Join** — joining distributed relations using dual hash functions (h₁ for partitioning, h₂ for build/probe)
- **Hash Skew Analysis** — studying the impact of data skew on parallel processing performance

### Architecture

```
┌─────────────────┐   ┌─────────────────┐
│   Site 1        │   │   Site 2        │
│   (Parts DB)    │   │   (Inventory DB)│
│   Port: 8001    │   │   Port: 8002    │
└────────┬────────┘   └────────┬────────┘
         │  h₁ partition       │  h₁ partition
         │  ship buckets       │  ship buckets
         └─────────┬───────────┘
                   ▼
         ┌─────────────────┐
         │   Coordinator   │
         │   Port: 8000    │
         │                 │
         │ • Receives      │
         │   buckets       │
         │ • Joins with h₂ │
         │   (parallel)    │
         │ • Dashboard     │
         └─────────────────┘
```

### Key Features

- **Dual Hash Functions**: h₁ (SHA-256) for partitioning, h₂ (MD5) for build/probe — prevents degenerate clustering
- **Parallel Joins**: `ProcessPoolExecutor` joins N bucket pairs concurrently
- **Real-time Dashboard**: WebSocket-based progress tracking (0-100% per phase)
- **Skew Analysis**: Zipf and hotspot distribution generators with visualization charts
- **Docker Deployment**: 6-container setup (3 FastAPI + 3 MySQL)

## Prerequisites

- **Docker & Docker Compose** (v2.0+)
- **Python 3.12+** (for local development and scripts)
- **pip** (Python package manager)

## Quick Start

```bash
# 1. Clone and enter the project
cd projectphantan

# 2. Generate synthetic data
pip install -r requirements.txt
python scripts/generate_data.py --parts=10000 --inventory=50000 --skew=uniform

# 3. Start all services
docker compose up --build -d

# 4. Seed databases
python scripts/seed_db.py

# 5. Open the dashboard
# Navigate to http://localhost:8000/dashboard
```

## Full Setup Guide

### 1. Install Dependencies

```bash
pip install -r requirements.txt
```

### 2. Generate Data

```bash
# Uniform distribution (baseline)
python scripts/generate_data.py --parts=10000 --inventory=50000 --skew=uniform

# Zipf distribution (natural skew)
python scripts/generate_data.py --parts=10000 --inventory=50000 --skew=zipf --skew-factor=2.0

# Hotspot distribution (artificial 10x skew)
python scripts/generate_data.py --parts=10000 --inventory=50000 --skew=hotspot --hot-ratio=10
```

### 3. Docker Compose

```bash
# Start all services (3 FastAPI + 3 MySQL)
docker compose up --build -d

# Check health
curl http://localhost:8000/health  # Coordinator
curl http://localhost:8001/health  # Site 1 (Parts)
curl http://localhost:8002/health  # Site 2 (Inventory)

# Seed databases
python scripts/seed_db.py

# Stop
docker compose down
```

### 4. Access the Dashboard

Open `http://localhost:8000/dashboard` in your browser:
- Select number of buckets (N = 4, 8, 16, 32)
- Choose distribution type
- Click "Start Join" to watch the pipeline execute in real-time
- View skew analysis in the summary panel

### 5. Run Benchmarks

```bash
# Run all benchmark configurations
python scripts/benchmark.py --buckets=4,8,16,32 --distributions=uniform,zipf

# Verify join correctness
python scripts/verify_join.py
```

## Project Structure

```
projectphantan/
├── docker-compose.yml          # 6-service Docker setup
├── requirements.txt            # Python dependencies
├── pyproject.toml              # Project config (ruff, mypy, pytest)
│
├── src/
│   ├── common/                 # Shared modules
│   │   ├── hash_utils.py       # h₁ (partition) + h₂ (probe) hash functions
│   │   ├── models.py           # SQLAlchemy ORM models (Part, Inventory)
│   │   ├── schemas.py          # Pydantic schemas for API + WebSocket
│   │   ├── config.py           # Environment-based configuration
│   │   └── db.py               # Database engine/session management
│   │
│   ├── site1/                  # Site 1: Parts database
│   │   ├── Dockerfile
│   │   ├── main.py             # FastAPI app (port 8001)
│   │   ├── routes.py           # API endpoints
│   │   └── services.py         # Partition logic using h₁
│   │
│   ├── site2/                  # Site 2: Inventory database
│   │   ├── Dockerfile
│   │   ├── main.py             # FastAPI app (port 8002)
│   │   ├── routes.py           # API endpoints
│   │   └── services.py         # Partition logic using h₁
│   │
│   └── coordinator/            # Coordinator: Join executor
│       ├── Dockerfile
│       ├── main.py             # FastAPI app (port 8000) + WebSocket
│       ├── routes.py           # API + trigger-join endpoint
│       ├── services.py         # Pipeline orchestration (4 phases)
│       ├── join_engine.py      # Grace Hash Join with h₂ + multiprocessing
│       ├── progress.py         # WebSocket progress tracker
│       └── static/             # Dashboard UI
│           ├── index.html
│           ├── style.css
│           └── app.js
│
├── scripts/
│   ├── generate_data.py        # Synthetic data generator (uniform/zipf/hotspot)
│   ├── seed_db.py              # Database seeder
│   ├── benchmark.py            # Performance benchmarking
│   └── verify_join.py          # Correctness verification
│
├── tests/
│   ├── conftest.py             # Shared test fixtures
│   ├── unit/
│   │   ├── test_hash_utils.py  # h₁/h₂ tests (17 tests)
│   │   └── test_join_engine.py # Join correctness tests (12 tests)
│   └── integration/
│
├── data/                       # Generated CSV datasets
├── results/                    # Benchmark results + charts
├── docs/                       # Project documentation
│
└── SPEC.md                     # Technical specification
```

## API Documentation

Once services are running, Swagger UI is available at:
- **Coordinator**: http://localhost:8000/docs
- **Site 1 (Parts)**: http://localhost:8001/docs
- **Site 2 (Inventory)**: http://localhost:8002/docs

### Key Endpoints

| Endpoint | Method | Description |
|----------|--------|-------------|
| `/health` | GET | Health check (all sites) |
| `/api/v1/parts` | GET | List parts (Site 1) |
| `/api/v1/inventory` | GET | List inventory (Site 2) |
| `/api/v1/partition` | POST | Partition data into N buckets |
| `/api/v1/trigger-join` | POST | Start the full join pipeline |
| `/api/v1/results/summary` | GET | Get join results summary |
| `/ws` | WebSocket | Real-time progress events |

## Running Tests

```bash
# All unit tests
python -m pytest tests/unit/ -v

# With coverage
python -m pytest tests/unit/ --cov=src/common --cov=src/coordinator/join_engine -v
```

## Theory References

- Özsu & Valduriez, "Principles of Distributed Database Systems"
  - Ch. 1: Distributed Database Architecture
  - Ch. 2: Distribution Design — Hash Partitioning
  - Ch. 4: Distributed Query Processing — Grace Hash Join

## License

This project is a course project for Distributed Database Systems.
