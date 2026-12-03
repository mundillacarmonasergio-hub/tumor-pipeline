# Tumor Pipeline | Healthcare Data Engineering

A reproducible, local **ELT pipeline** that ingests an external brain-tumor CSV into PostgreSQL, standardizes data with dbt, builds analytical marts and runs data-quality checks through Apache Airflow.

**Portfolio project · Python · PostgreSQL · dbt · Airflow · Docker**

> Educational data-engineering project, not a medical product. The dataset's clinical provenance and representativeness are not established. All aggregates describe the dataset only.

## Architecture

```mermaid
flowchart LR
    CSV["External CSV"] --> PY["Python / streaming COPY"]
    PY --> RAW[("raw.tumores")]
    RAW --> STG["dbt staging"]
    STG --> M1["Tumor type mart"]
    STG --> M2["Country mart"]
    M1 --> BI["SQL / BI consumers"]
    M2 --> BI
    STG --> QA["Data quality tests"]
    M1 --> QA
    M2 --> QA
    AF["Airflow"] -. orchestrates .-> PY
    AF -. orchestrates .-> STG
    AF -. orchestrates .-> QA
```

See [architecture and design decisions](docs/architecture.md) for model grain, failure handling and limitations.

## Engineering capabilities

| Capability | Implementation |
|---|---|
| Ingestion | Python, psycopg2 COPY, SHA-256 snapshot detection and transactional full refresh |
| Storage | PostgreSQL 16; raw, staging and analytical layers |
| Transformation | dbt SQL models, reusable Yes/No macro, explicit types |
| Orchestration | Airflow DAG: ingestion → dbt build (dependency-aware tests) |
| Data quality | Key uniqueness, non-null checks, accepted values, age range and aggregate reconciliation |
| Consumption | Two analytical marts ready for SQL exploration and future BI integration |
| Environment | Docker Compose and environment-based configuration |

### Data model

| Model | Grain | Materialization |
|---|---|---|
| `raw.tumores` | One source record | Table |
| `staging.stg_tumores` | One standardized source record | View |
| `staging_marts.mart_tumor_type_summary` | One normalized tumor type label | Table |
| `staging_marts.mart_country_summary` | One normalized country label | Table |

The mart schema name follows dbt's default target/custom-schema naming convention. The identity is the CSV row position within a snapshot; it is reproducible on replay of the same file, not a stable patient key across reordered or edited snapshots.

## Run locally

Prerequisites: Docker, Docker Compose and the source CSV.

```bash
git clone https://github.com/mundillacarmonasergio-hub/tumor-pipeline.git
cd tumor-pipeline
cp .env.example .env
```

Configure `.env` with local credentials. Download the [external dataset](https://www.kaggle.com/datasets/ankushpanday1/brain-tumor-prediction-dataset) and save it as `data/raw/tumores.csv`. Review the source's terms before use; the raw dataset is not bundled.

```bash
docker compose up -d --build
docker compose logs airflow | grep "Password for user"
```

On PowerShell, use `Copy-Item .env.example .env` and `docker compose logs airflow | Select-String "Password for user"`.

Open Airflow at http://localhost:8080, sign in as `admin` with the generated password, and trigger the `tumor_pipeline` DAG. Its two tasks execute in sequence. PostgreSQL is exposed locally on port 5440.

### Explore the outputs

After a successful run:

```sql
SELECT * FROM staging_marts.mart_tumor_type_summary
ORDER BY record_count DESC;

SELECT country, record_count, malignant_label_pct
FROM staging_marts.mart_country_summary
ORDER BY record_count DESC;
```

These counts and percentages refer to dataset labels, not disease incidence or clinical predictions.

## Data quality and trade-offs

- The ingestion transaction prevents a failed load from leaving the raw table empty. PostgreSQL COPY streams data from a disk-backed temporary snapshot; SHA-256 detects unchanged inputs, and raw.ingestion_audit stores successful loads. The skip check verifies the previous digest and row count, not the integrity of every row.
- Changed files are full-refresh snapshots. The loader skips unchanged files; this is file-level change detection, not row-level CDC or incremental upserts. CSV null parsing now follows PostgreSQL COPY semantics.
- Staging converts empty text, column types, Yes/No values and blood pressure fields.
- Mart tests check that aggregate counts reconcile to staging, and that component counts add up.
- The pipeline uses PostgreSQL rather than Spark or Kafka: distributed compute and streaming are unnecessary for this batch use case at the documented scale.
- Previous project notes reported approximately 250,000 records, including inconsistent source labels and blood-pressure values. These are historical observations, not results newly reproduced in this portfolio update.
- The new mart models and reconciliation test require a full local run before they can be described as validated. A failed dbt test does not roll back previously materialized models.

## Repository layout

```text
airflow/
  Dockerfile
  dags/tumor_pipeline.py
dbt_project/
  models/staging/
  models/marts/
  macros/
  tests/
ingest/ingest.py
docs/architecture.md
scripts/                  # fixture, integration checks, ingestion benchmark
docker-compose.yml
.env.example
```

## Reproducible benchmarks and integration checks

See [benchmark methodology](docs/benchmark.md). No speedup is claimed until measured. Integration tests require a disposable database named `tumor_pipeline_test` and `ALLOW_DESTRUCTIVE_TESTS=1`. Do not run these tests against the real dataset.

## Roadmap

- [x] Batch ingestion and typed staging
- [x] dbt transformations and quality checks
- [x] Airflow orchestration and local Docker environment
- [x] Analytical mart SQL and reconciliation tests implemented
- [ ] Execute and capture the expanded pipeline end to end
- [x] Add synthetic fixture generator and integration test scripts (execution pending)
- [x] Add reproducible snapshot-row identity and benchmark script (measurements pending)
- [ ] Publish a BI dashboard and validated screenshots
- [ ] Verify CI, lock dependencies and configure scheduled execution

No clinical classification model is included.

---

Documentation is written in English to make the project easier to review internationally.
