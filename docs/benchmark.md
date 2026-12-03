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

**No measured performance results are published yet.** The expected gain from bulk loading is a hypothesis until benchmarked in the actual environment.
