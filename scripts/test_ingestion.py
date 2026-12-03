"""Integration checks. Run ONLY against a disposable test database."""
import csv
import os
import tempfile
from pathlib import Path

from ingest.ingest import connect, load
from scripts.generate_fixture import generate


def state():
    conn = connect()
    try:
        with conn, conn.cursor() as cur:
            cur.execute("SELECT count(*), min(_source_row), max(_source_row) FROM raw.tumores")
            raw = cur.fetchone()
            cur.execute("SELECT count(*) FROM raw.ingestion_audit")
            return raw, cur.fetchone()[0]
    finally:
        conn.close()


def main():
    if os.getenv("ALLOW_DESTRUCTIVE_TESTS") != "1":
        raise RuntimeError("Use a disposable test database and set ALLOW_DESTRUCTIVE_TESTS=1")
    if os.environ.get("POSTGRES_DB") != "tumor_pipeline_test":
        raise RuntimeError("Expected disposable database tumor_pipeline_test")
    with tempfile.TemporaryDirectory() as tmp:
        first = Path(tmp) / "first.csv"
        second = Path(tmp) / "second.csv"
        generate(first, 100)
        generate(second, 101)
        assert load(first, force=True)["status"] == "loaded"
        initial = state()
        assert initial[0] == (100, 1, 100)
        assert load(first)["status"] == "skipped"
        assert state() == initial
        broken = Path(tmp) / "broken.csv"
        broken.write_bytes(first.read_bytes() + b'bad,short\n')
        try:
            load(broken)
        except Exception:
            pass
        else:
            raise AssertionError("Invalid snapshot unexpectedly loaded")
        assert state() == initial, "Failed load did not roll back"
        assert load(second)["status"] == "loaded"
        assert state() == ((101, 1, 101), initial[1]+1)
        assert load(first)["status"] == "loaded"
        assert state() == ((100, 1, 100), initial[1]+2)
    print("PASS: identity, replay, rollback, changed snapshot, A→B→A")


if __name__ == "__main__":
    main()
