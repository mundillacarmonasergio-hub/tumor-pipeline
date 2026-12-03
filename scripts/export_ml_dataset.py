"""Publish a versioned CSV + manifest bundle for a downstream ML consumer."""
import argparse
import csv
import hashlib
import json
import os
import tempfile
import zipfile
from datetime import datetime, timezone
from pathlib import Path

from psycopg2 import sql
from ingest.ingest import connect

from scripts.ml_contract import (
    COLUMNS, FEATURES, FEATURE_TYPES, METADATA, TARGET, TARGET_MAPPING,
    VERSION, verify_bundle,
)


def sha256(path):
    digest = hashlib.sha256()
    with Path(path).open("rb") as stream:
        for chunk in iter(lambda: stream.read(1024*1024), b""):
            digest.update(chunk)
    return digest.hexdigest()


def export(output):
    output = Path(output)
    output.mkdir(parents=True, exist_ok=True)
    conn = connect()
    try:
        conn.set_session(isolation_level="REPEATABLE READ", readonly=True)
        with tempfile.TemporaryDirectory(dir=output) as temp:
            temp = Path(temp)
            dataset = temp / "dataset.csv"
            with conn, conn.cursor() as cur:
                cur.execute("SELECT file_sha256,row_count FROM raw.ingestion_audit ORDER BY run_id DESC LIMIT 1")
                source = cur.fetchone()
                if not source:
                    raise ValueError("No successful source load")
                digest, source_rows = source
                cur.execute("SELECT count(*) FROM raw.tumores")
                if cur.fetchone()[0] != source_rows:
                    raise ValueError("Raw row count differs from audited source")
                cur.execute("SELECT count(*), count(*) FILTER (WHERE source_sha256 IS DISTINCT FROM %s), count(DISTINCT record_id), count(*) FILTER (WHERE target_malignant IS NULL OR target_malignant NOT IN (0,1)) FROM staging_ml.ml_tumor_classification", (digest,))
                rows, stale, unique_ids, invalid_labels = cur.fetchone()
                if not rows or stale or unique_ids != rows or invalid_labels:
                    raise ValueError("ML relation is empty, stale or violates its contract")
                cur.execute("SELECT count(*) FROM staging.stg_tumores WHERE tumor_type IN ('benign','malignant')")
                if rows != cur.fetchone()[0]:
                    raise ValueError("ML row count differs from eligible staging records")
                differences = sql.SQL(" OR ").join(
                    sql.SQL("m.{0} IS DISTINCT FROM s.{0}").format(sql.Identifier(f))
                    for f in FEATURES)
                cur.execute(sql.SQL("""
                    SELECT EXISTS (
                        SELECT 1 FROM staging_ml.ml_tumor_classification m
                        FULL OUTER JOIN (
                            SELECT * FROM staging.stg_tumores
                            WHERE tumor_type IN ('benign','malignant')
                        ) s USING (record_id)
                        WHERE m.record_id IS NULL OR s.record_id IS NULL
                           OR m.target_malignant IS DISTINCT FROM
                              CASE s.tumor_type WHEN 'benign' THEN 0 WHEN 'malignant' THEN 1 END
                           OR {}
                    )
                """).format(differences))
                if cur.fetchone()[0]:
                    raise ValueError("ML values differ from current staging data")
                cur.execute("SELECT target_malignant,count(*) FROM staging_ml.ml_tumor_classification GROUP BY 1 ORDER BY 1")
                classes = {str(label): count for label,count in cur.fetchall()}
                if set(classes) != {"0","1"}:
                    raise ValueError("Both classes are required for binary training data")
                cur.execute(sql.SQL("SELECT {} FROM staging_ml.ml_tumor_classification").format(
                    sql.SQL(", ").join(sql.SQL("count(*) FILTER (WHERE {} IS NULL)").format(sql.Identifier(f)) for f in FEATURES)))
                missing = dict(zip(FEATURES,cur.fetchone()))
                query = sql.SQL("COPY (SELECT {} FROM staging_ml.ml_tumor_classification ORDER BY record_id) TO STDOUT WITH (FORMAT CSV, HEADER TRUE)").format(
                    sql.SQL(", ").join(map(sql.Identifier,COLUMNS)))
                with dataset.open("wb") as stream:
                    cur.copy_expert(query.as_string(conn),stream)
            # Verify serialized row count and schema before publishing.
            with dataset.open(encoding="utf-8",newline="") as stream:
                reader = csv.reader(stream)
                if tuple(next(reader,())) != COLUMNS or sum(1 for _ in reader) != rows:
                    raise ValueError("CSV serialization violates contract")
            dataset_hash = sha256(dataset)
            manifest = {
                "contract_version": VERSION, "created_at_utc": datetime.now(timezone.utc).isoformat(),
                "source_sha256": digest, "source_rows": source_rows,
                "dataset_sha256": dataset_hash, "dataset_rows": rows,
                "excluded_rows": source_rows-rows, "class_counts": classes,
                "missing_feature_counts": missing, "features": list(FEATURES),
                "target": TARGET, "target_mapping": TARGET_MAPPING,
                "feature_types": FEATURE_TYPES,
                "metadata": list(METADATA),
                "limitations": "Educational data; provenance and feature timing unverified. No clinical validation."
            }
            archive = temp / "bundle.zip"
            with zipfile.ZipFile(archive,"w",compression=zipfile.ZIP_DEFLATED) as z:
                z.write(dataset,"dataset.csv")
                z.writestr("manifest.json",json.dumps(manifest,indent=2)+"\n")
            verify_bundle(archive)
            destination = output / f"ml-{digest}-{dataset_hash}.zip"
            os.replace(archive,destination)
            print(json.dumps({"bundle":str(destination),**manifest},indent=2))
            return destination
    finally:
        conn.close()


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--output",type=Path,default=Path("data/exports"))
    args=parser.parse_args()
    export(args.output)
