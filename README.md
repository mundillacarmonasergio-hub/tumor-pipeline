# Tumor Pipeline | Data Engineering for ML Classification

A reproducible, local **ELT pipeline** that ingests an external brain-tumor CSV into PostgreSQL, standardizes data with dbt, builds a dedicated supervised-learning input table, supplementary analytical marts and runs data-quality checks through Apache Airflow.

**Portfolio project · Python · PostgreSQL · dbt · Airflow · Docker**

> Educational data-engineering project, not a medical product. The dataset's clinical provenance and representativeness are not established. All aggregates describe the dataset only.

## Architecture

```mermaid
flowchart LR
    CSV["External CSV"] --> PY["Python / streaming COPY"]
    PY --> RAW[("raw.tumores")]
    RAW --> STG["dbt staging"]
    STG --> ML["ML feature and label table"]
    ML --> PUB["Validated CSV + manifest bundle"]
    PUB --> MODEL["Downstream binary classifier (out of scope)"]
    ML --> QA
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
| Orchestration | Airflow DAG: ingestion → dbt build (dependency-aware tests) → publish ML dataset |
| Data quality | Key uniqueness, non-null checks, accepted values, age range and aggregate reconciliation |
| Consumption | Dedicated candidate ML training dataset plus two supplementary analytical marts |
| Environment | Docker Compose and environment-based configuration |

### Data model

| Model | Grain | Materialization |
|---|---|---|
| `raw.tumores` | One source record | Table |
| `staging.stg_tumores` | One standardized source record | View |
| `staging_ml.ml_tumor_classification` | One labeled source record | Table |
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

Open Airflow at http://localhost:8080, sign in as `admin` with the generated password, and trigger the `tumor_pipeline` DAG. Its three tasks execute in sequence. The last task publishes a versioned CSV/JSON ZIP only after dbt build succeeds. PostgreSQL is exposed locally on port 5440.

### Primary output: classification dataset

The new model exposes an explicit candidate feature allowlist and binary label: 0 benign, 1 malignant. Potential post-outcome variables are excluded by default. See [ML consumption contract](docs/ml-consumption.md) for exclusions, split strategy and caveats. Source provenance and timing are not established; no claim that leakage is eliminated. [CI run #17](https://github.com/mundillacarmonasergio-hub/tumor-pipeline/actions/runs/47154516814) verified the ML table with 1,000 synthetic rows: 21 data tests and 4 models passed (25/25, no warnings or errors). Original source and clinical suitability remain unverified.

### Deliver data to the ML consumer

Run `python -m scripts.export_ml_dataset` from the repository root with the database environment configured, after a successful dbt build. The Airflow DAG also runs it automatically. The ZIP in `data/exports/` contains the typed feature/label CSV plus a manifest with the source and output SHA-256, feature contract, target mapping, missingness, class counts and row counts. The exporter rejects stale or invalid input and writes the ZIP atomically. Exports are gitignored. See [the consumer contract](docs/ml-consumption.md). [CI run #37](https://github.com/mundillacarmonasergio-hub/tumor-pipeline/actions/runs/47157114516) verified the export contract, checksums, class balance, source provenance and stale-publication rejection with 1,000 synthetic rows; dbt passed 23 tests and 4 models (27/27). Original CSV and Docker/Airflow execution remain unverified.

### Consumer-side validation

The shared versioned ML schema (`scripts/ml_contract.py`) is used by the exporter and can be run independently by the downstream consumer:

```bash
python -m scripts.ml_contract path/to/bundle.zip
```

It checks typed CSV values, ordered identities, checksums, target mapping, class counts and missingness without connecting to PostgreSQL. Publication additionally reconciles every candidate feature and label with current staging. These checks detect accidental inconsistencies, not clinical validity or maliciously re-signed data.

### Scale and quality evidence

[CI run #54](https://github.com/mundillacarmonasergio-hub/tumor-pipeline/actions/runs/47159542877) validated the strengthened contract and export flow with 1,000 and 250,000 synthetic records. At the larger scale, ingestion loaded 250,000 rows in 0.635 s (loader-reported wall time on the CI runner), dbt passed 23 tests and 4 models in 2.04 s (dbt-reported execution time), and the independent verifier accepted all 250,000 exported records. These are separate timings, not end-to-end DAG duration. The original source CSV and full Docker/Airflow environment still require separate testing.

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
- The new marts and reconciliation test passed synthetic CI; the original external dataset and Airflow container still require end-to-end validation. A failed dbt test does not roll back previously materialized models.

## Repository layout

```text
airflow/
  Dockerfile
  dags/tumor_pipeline.py
dbt_project/
  models/staging/
  models/marts/
  models/ml/
  macros/
  tests/
ingest/ingest.py
docs/architecture.md
scripts/                  # fixture, integration checks, ingestion benchmark
docker-compose.yml
.env.example
```

## Reproducible benchmarks and integration checks

See [benchmark methodology](docs/benchmark.md). CI run [#3](https://github.com/mundillacarmonasergio-hub/tumor-pipeline/actions/runs/47152356895) passed 16 dbt data tests and 3 models on 1,000 synthetic rows; three isolated ingestion runs yielded median pandas 71.72 ms vs COPY 4.19 ms (17.13x). This is not a full-pipeline or original-dataset benchmark. Integration tests require a disposable database named `tumor_pipeline_test` and `ALLOW_DESTRUCTIVE_TESTS=1`. Do not run these tests against the real dataset.

## Roadmap

- [x] Batch ingestion and typed staging
- [x] dbt transformations and quality checks
- [x] Airflow orchestration and local Docker environment
- [x] Analytical mart SQL and reconciliation tests implemented
- [ ] Execute and capture the expanded pipeline end to end
- [x] Add synthetic fixture generator and integration test scripts (synthetic CI passed)
- [x] Add reproducible snapshot-row identity and benchmark script (1,000-row synthetic CI measurement recorded)
- [ ] Publish a BI dashboard and validated screenshots
- [x] Verify synthetic PostgreSQL/dbt CI
- [ ] Lock dependencies and configure scheduled execution

The project supplies candidate data for downstream ML; no clinical classifier, trained model or diagnostic claim is included.

---

Documentation is written in English to make the project easier to review internationally.
