# Tumor Pipeline | Healthcare Data Engineering

A reproducible, local **ELT pipeline** that ingests an external brain-tumor CSV into PostgreSQL, standardizes data with dbt, builds analytical marts and runs data-quality checks through Apache Airflow.

**Portfolio project · Python · PostgreSQL · dbt · Airflow · Docker**

> Educational data-engineering project, not a medical product. The dataset's clinical provenance and representativeness are not established. All aggregates describe the dataset only.

## Architecture

```mermaid
flowchart LR
    CSV["External CSV"] --> PY["Python / pandas"]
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
| Ingestion | Python, pandas and SQLAlchemy; transactional full refresh |
| Storage | PostgreSQL 16; raw, staging and analytical layers |
| Transformation | dbt SQL models, reusable Yes/No macro, explicit types |
| Orchestration | Airflow DAG: ingestion → dbt run → dbt test |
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

The mart schema name follows dbt's default target/custom-schema naming convention. Neither the source row number nor the staging identifier should be treated as a stable patient identifier.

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

Open Airflow at http://localhost:8080, sign in as `admin` with the generated password, and trigger the `tumor_pipeline` DAG. Its three tasks execute in sequence. PostgreSQL is exposed locally on port 5440.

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

- The ingestion transaction prevents a failed load from leaving the raw table empty.
- The full-refresh approach avoids accumulating duplicate rows on repeated loads; it does not retain historical snapshots or implement CDC.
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
docker-compose.yml
.env.example
```

## Roadmap

- [x] Batch ingestion and typed staging
- [x] dbt transformations and quality checks
- [x] Airflow orchestration and local Docker environment
- [x] Analytical mart SQL and reconciliation tests implemented
- [ ] Execute and capture the expanded pipeline end to end
- [ ] Add synthetic fixture data and automated integration tests
- [ ] Introduce a stable source-record key and benchmark ingestion
- [ ] Publish a BI dashboard and validated screenshots
- [ ] Configure CI, version locking and scheduled execution

No clinical classification model is included.

---

Documentation is written in English to make the project easier to review internationally.
