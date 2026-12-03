"""Streaming CSV snapshot loader with transactional COPY and audit history."""
import csv
import hashlib
import io
import json
import logging
import os
import tempfile
import time
from pathlib import Path

import psycopg2
from psycopg2 import sql
from dotenv import load_dotenv

load_dotenv()
LOG = logging.getLogger(__name__)
CSV_PATH = Path(os.getenv("TUMOR_CSV_PATH", "data/raw/tumores.csv"))
REQUIRED_COLUMNS = (
    "Age", "Gender", "Country", "Tumor_Size", "Tumor_Location", "MRI_Findings",
    "Genetic_Risk", "Smoking_History", "Alcohol_Consumption", "Radiation_Exposure",
    "Head_Injury_History", "Chronic_Illness", "Blood_Pressure", "Diabetes",
    "Tumor_Type", "Treatment_Received", "Survival_Rate(%)", "Tumor_Growth_Rate",
    "Family_History", "Symptom_Severity", "Brain_Tumor_Present",
)
CHUNK_SIZE = 1024 * 1024


def connect():
    return psycopg2.connect(
        host=os.getenv("POSTGRES_HOST", "localhost"),
        port=os.getenv("POSTGRES_PORT", "5440"),
        user=os.environ["POSTGRES_USER"],
        password=os.environ["POSTGRES_PASSWORD"],
        dbname=os.environ["POSTGRES_DB"],
        connect_timeout=10,
    )


def validate_header(header):
    if not header or any(not c.strip() or "\x00" in c for c in header):
        raise ValueError("CSV contains an empty or invalid header")
    if len(set(header)) != len(header):
        raise ValueError("CSV contains duplicate column names")
    if "_source_row" in header or any(len(c.encode("utf-8")) > 63 for c in header):
        raise ValueError("CSV contains a reserved or oversized column name")
    missing = set(REQUIRED_COLUMNS) - set(header)
    if missing:
        raise ValueError(f"CSV missing required columns: {sorted(missing)}")
    return header


def capture_snapshot(path, target):
    """Hash and capture the same bytes; memory remains bounded by chunk size."""
    digest = hashlib.sha256()
    with Path(path).open("rb") as source:
        for chunk in iter(lambda: source.read(CHUNK_SIZE), b""):
            digest.update(chunk)
            target.write(chunk)
    target.seek(0)
    return digest.hexdigest()


def read_header(snapshot):
    wrapper = io.TextIOWrapper(snapshot, encoding="utf-8-sig", newline="")
    try:
        return validate_header(next(csv.reader(wrapper), []))
    finally:
        wrapper.detach()
        snapshot.seek(0)


def load(path=CSV_PATH, force=False):
    started = time.perf_counter()
    # Disk-backed temporary snapshot avoids reading the entire dataset into RAM.
    with tempfile.TemporaryFile(mode="w+b") as snapshot:
        digest = capture_snapshot(path, snapshot)
        columns = read_header(snapshot)
        conn = connect()
        try:
            with conn, conn.cursor() as cur:
                cur.execute("SELECT pg_advisory_xact_lock(42173, 1)")
                cur.execute("CREATE SCHEMA IF NOT EXISTS raw")
                cur.execute("""
                    CREATE TABLE IF NOT EXISTS raw.ingestion_audit (
                        run_id bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
                        file_sha256 text NOT NULL,
                        row_count bigint NOT NULL CHECK (row_count > 0),
                        loaded_at timestamptz NOT NULL DEFAULT clock_timestamp(),
                        elapsed_seconds double precision NOT NULL
                    )
                """)
                cur.execute("SELECT to_regclass('raw.tumores')")
                exists = cur.fetchone()[0] is not None
                if exists:
                    cur.execute("""
                        SELECT EXISTS (
                            SELECT 1 FROM information_schema.columns
                            WHERE table_schema='raw' AND table_name='tumores'
                              AND column_name='_source_row' AND is_identity='YES'
                        )
                    """)
                    has_identity = cur.fetchone()[0]
                    cur.execute("""
                        SELECT file_sha256, row_count FROM raw.ingestion_audit
                        ORDER BY run_id DESC LIMIT 1
                    """)
                    previous = cur.fetchone()
                    if not force and has_identity and previous and previous[0] == digest:
                        cur.execute("SELECT count(*) FROM raw.tumores")
                        if cur.fetchone()[0] == previous[1]:
                            result = {"status": "skipped", "rows": previous[1],
                                      "sha256": digest, "seconds": time.perf_counter()-started}
                            LOG.info("%s", json.dumps(result))
                            return result
                cur.execute("""
                    CREATE TABLE IF NOT EXISTS raw.tumores (
                        _source_row bigint GENERATED ALWAYS AS IDENTITY
                    )
                """)
                cur.execute("""
                    ALTER TABLE raw.tumores ADD COLUMN IF NOT EXISTS
                        _source_row bigint GENERATED ALWAYS AS IDENTITY
                """)
                for col in columns:
                    cur.execute(sql.SQL("ALTER TABLE raw.tumores ADD COLUMN IF NOT EXISTS {} text")
                                .format(sql.Identifier(col)))
                cur.execute("TRUNCATE raw.tumores RESTART IDENTITY")
                statement = sql.SQL("COPY raw.tumores ({}) FROM STDIN WITH (FORMAT CSV, HEADER TRUE, ENCODING 'UTF8')").format(
                    sql.SQL(", ").join(map(sql.Identifier, columns))
                )
                cur.copy_expert(statement.as_string(conn), snapshot)
                cur.execute("SELECT count(*) FROM raw.tumores")
                rows = cur.fetchone()[0]
                if not rows:
                    raise ValueError("Refusing to publish an empty snapshot")
                elapsed = time.perf_counter() - started
                cur.execute("""
                    INSERT INTO raw.ingestion_audit(file_sha256,row_count,elapsed_seconds)
                    VALUES (%s,%s,%s)
                """, (digest, rows, elapsed))
            result = {"status": "loaded", "rows": rows, "sha256": digest,
                      "seconds": time.perf_counter()-started}
            LOG.info("%s", json.dumps(result))
            return result
        finally:
            conn.close()


if __name__ == "__main__":
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
    load(force=os.getenv("FORCE_RELOAD", "false").lower() == "true")
