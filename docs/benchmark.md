# Reproducible performance measurement

The previous implementation loaded the entire CSV into pandas and used DataFrame.to_sql. The revised ingestion uses a disk-backed snapshot, SHA-256, streaming PostgreSQL COPY, a transaction and an audit record. It skips reloading an unchanged snapshot when its recorded row count still matches the live raw table.

## Benchmark procedure

Use a disposable local PostgreSQL database. Install the same Python packages used by the Airflow image (pandas, SQLAlchemy, psycopg2-binary, python-dotenv). Run from the repository root:

```bash
python scripts/generate_fixture.py --output /tmp/tumor-benchmark.csv --rows 250000
python -m scripts.benchmark /tmp/tumor-benchmark.csv --runs 3
```

Set POSTGRES_HOST, POSTGRES_PORT, POSTGRES_USER, POSTGRES_PASSWORD and POSTGRES_DB in your environment or .env file. The benchmark creates a unique temporary-purpose schema in a transaction and rolls it back. Both methods use the same CSV and database. It alternates order and verifies row-count agreement. It measures table creation and ingestion but not audit, hashing, commit, dbt or Airflow overhead. CSV null parsing differs between pandas and PostgreSQL COPY, so equal counts are not proof of full value equivalence. Use the synthetic fixture for comparisons.

Report the hardware, PostgreSQL version, row count, median times and ratio. Record the full DAG duration separately.

## Measured synthetic CI result (2026-12-03)

[GitHub Actions run 47152356895](https://github.com/mundillacarmonasergio-hub/tumor-pipeline/actions/runs/47152356895), PostgreSQL 16, Ubuntu GitHub-hosted runner, 1,000 synthetic rows, three runs per method:

| Method | Median elapsed |
|---|---:|
| pandas / to_sql | 0.071717495 s |
| PostgreSQL COPY | 0.004187239 s |

Ratio = 0.071717495 / 0.004187239 = 17.13x; elapsed-time reduction = 94.16%. CI also passed 16 dbt data tests and 3 models. These timings exclude the full DAG, commit and snapshot hashing. They cannot be extrapolated to the original dataset; run the 250,000-row benchmark and the original full pipeline separately.
