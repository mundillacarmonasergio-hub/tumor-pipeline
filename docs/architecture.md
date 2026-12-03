# Architecture and engineering decisions

## Data flow

```mermaid
flowchart LR
    CSV["External CSV"] --> PY["Python ingestion"]
    PY --> RAW[("PostgreSQL: raw.tumores")]
    RAW --> STG["dbt: stg_tumores"]
    STG --> ML["dbt: ml_tumor_classification"]
    ML --> PUB["Versioned dataset + manifest"]
    PUB --> MODEL["Downstream ML (out of scope)"]
    ML --> QA
    STG --> M1["dbt: mart_tumor_type_summary"]
    STG --> M2["dbt: mart_country_summary"]
    M1 --> BI["BI / SQL consumers"]
    M2 --> BI
    STG --> QA["dbt data tests"]
    M1 --> QA
    M2 --> QA
    AF["Airflow DAG"] -.-> PY
    AF -.-> STG
    AF -.-> QA
```

## Model contracts

| Layer | Grain | Responsibility |
|---|---|---|
| Raw | One CSV record | Preserve source values as strings, with CSV missing-value parsing |
| Staging | One source record | Normalize strings and cast types |
| ML | One labeled source record | Explicit feature allowlist and binary target; see [ML contract](ml-consumption.md) |
| Tumor type mart | One normalized tumor type label | Descriptive counts, mean age and presence-flag breakdown |
| Country mart | One normalized country label | Descriptive counts by label and dataset proportions |

The loader uses PostgreSQL COPY and a disk-backed, SHA-256 hashed snapshot. Identical files are skipped when the last successful digest and row count match. Changed files trigger a transactional full refresh with a restarted identity sequence; raw is not a history of all snapshots. The source row identity is reproducible within identical snapshots, not a persistent business key. Row-level CDC is intentionally not claimed.

## Quality and failure handling

The Airflow DAG runs ingestion, dbt build (dependency-aware tests), then ML bundle publication. Export reads a repeatable-read database snapshot and rejects stale source checksums or invalid labels before writing a ZIP atomically. A single active DAG run and a transaction advisory lock protect cooperating loaders. The staging tests check key completeness, uniqueness, allowed labels and age constraints. Mart tests check uniqueness and completeness of group keys and count reconciliation against staging. A failed downstream test marks the Airflow task as failed; it does not automatically roll back materialized dbt tables. Atomic publication of validated marts would be a further enhancement.

## Design choices

- PostgreSQL is sufficient for the documented dataset size; Spark or a streaming platform would add unnecessary complexity for this batch use case.
- SQL transformations remain versioned in dbt rather than being embedded in ingestion code.
- Docker Compose provides a local reproducible environment, not a production deployment.
- No credentials or raw dataset should be committed to the repository.
- The dataset is an educational external dataset. Its provenance and representativeness must not be assumed. No clinical prediction, diagnosis or population-level claim is made.

## Next milestones

1. Run the entire DAG on a fresh checkout, record the output of dbt tests and verify the actual input row count.
2. Synthetic fixture, integration checks and dbt build passed CI; repeat on the original dataset.
3. The 1,000-row COPY benchmark is recorded; measure at 250,000 rows and investigate stable source identifiers across snapshots.
4. Publish a dashboard using only aggregate, non-identifying data.
5. Add CI and dependency locking after validating the versions in a clean environment.
