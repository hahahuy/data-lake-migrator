# Data Lake Migration Toolkit

Config-driven, resumable data migration from relational databases (PostgreSQL/MySQL) to a queryable data lake (Parquet on S3-compatible storage) with row-level verification.

## Problem

Every growing company eventually needs to move data from production databases into a data lake for analytics. Naive approaches break on:
- **Schema evolution** — new columns, type changes mid-migration
- **Resumability** — a 6-hour migration that restarts from scratch on failure
- **Verification** — no way to prove the lake matches the source row-for-row
- **Partition strategy** — wrong layout kills query performance

This toolkit solves all four with a focused, single-machine approach for 10-50GB databases.

## Quick Start

```bash
# Start infrastructure
docker compose up -d

# Seed sample data
docker compose exec postgres psql -U migrator -d payments -f sample-data/seed_transactions.sql

# Run migration
pip install -e ".[dev]"
python -m src.flow --config pipeline.yaml
```

## Architecture

```
Source DB ──▶ Extractor ──▶ Transformer ──▶ Writer ──▶ S3/MinIO
                  │              │              │
                  ▼              ▼              ▼
            Checkpointer    Schema Events    Manifest
            (SQLite)        (JSON log)       (JSON)
                                              │
                                              ▼
                                         Verifier
                                     (DuckDB EXCEPT)
```

### Components

| Component | Responsibility |
|-----------|---------------|
| **Extractor** | Cursor-based batch reader with watermark tracking. PostgreSQL via asyncpg |
| **Transformer** | Type mapping, partition column computation, schema drift detection |
| **Writer** | Parquet output to S3 with configurable file sizing and manifest tracking |
| **Checkpointer** | SQLite-backed watermark store for resumable migration |
| **Verifier** | Row-level consistency: md5 checksums via DuckDB EXCEPT queries |
| **Manifest** | Partition manifest read/write for migration state tracking |

## Recovery Walkthrough

1. Migrating `transactions` (1M rows, batch size 10K, cursor on `id`)
2. Batches 1-50 process successfully; watermark persisted at `id=500000`
3. Batch 51 crashes (power failure, network drop, etc.)
4. On restart, Prefect re-runs from the checkpoint
5. Extractor queries: `SELECT * FROM transactions WHERE id > 500000 ORDER BY id LIMIT 10000`
6. Batch 51 re-processes rows 500001-510000 — no data loss, no duplicates

## Verification

After migration, the verifier runs DuckDB EXCEPT queries to compare source vs lake:

```
source_count: 48532
lake_count:   48532
matched:      48530
missing:      []
corrupted:    [{id: 19234, source_cksum: "a1b2...", lake_cksum: "c3d4..."}]
checksum_ok:  false
```

Corrupted rows are flagged in reports under `_verification/{table}/`. Checksum mismatches do not fail the flow — they produce a human-readable report for review.

## Directory Layout (on S3)

```
data-lake/
├── transactions/
│   ├── year=2026/month=01/day=01/part-00001.zstd.parquet
│   └── ...
├── _manifests/{table}/manifest.json
├── _schema_events/{table}/{timestamp}.json
├── _verification/{table}/run-{timestamp}.json
└── _tombstones/{table}/...
```

## Configuration

See `pipeline.yaml` for the full configuration schema. Key options:

| Option | Default | Description |
|--------|---------|-------------|
| `batch_size` | 10000 | Rows per batch |
| `target_file_size_mb` | 128 | Target Parquet file size |
| `compression` | zstd | Parquet compression codec |
| `schema_overrides` | {} | Column type overrides (e.g. jsonb→string) |

## Development

```bash
# Install dev dependencies
pip install -e ".[dev]"

# Run unit tests (no Docker required)
pytest tests/ -v -k "not e2e"

# Run all tests (requires Docker for testcontainers)
pytest tests/ -v
```

## Technologies

Python, Prefect, DuckDB, PyArrow, asyncpg, boto3, MinIO, PostgreSQL, testcontainers.
