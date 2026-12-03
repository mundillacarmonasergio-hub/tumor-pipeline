"""Exercise the bundle contract on a disposable CI database after dbt build."""
import csv
import hashlib
import io
import json
import os
import tempfile
import zipfile
from pathlib import Path

from ingest.ingest import connect
from scripts.export_ml_dataset import COLUMNS, FEATURES, TARGET, export
from scripts.ml_contract import verify_bundle


def main():
    if os.environ.get("POSTGRES_DB") != "tumor_pipeline_test" or os.getenv("ALLOW_DESTRUCTIVE_TESTS") != "1":
        raise RuntimeError("Disposable database required")
    with tempfile.TemporaryDirectory() as output:
        bundle=export(output)
        with zipfile.ZipFile(bundle) as z:
            manifest=json.loads(z.read("manifest.json"))
            payload=z.read("dataset.csv")
            reader=csv.DictReader(io.StringIO(payload.decode()))
            assert tuple(reader.fieldnames)==COLUMNS
            rows=list(reader)
            assert manifest["dataset_rows"]==len(rows)==1000
            assert manifest["class_counts"]=={"0":500,"1":500}
            assert manifest["dataset_sha256"]==hashlib.sha256(payload).hexdigest()
            assert manifest["features"]==list(FEATURES)
            assert all(row["source_sha256"]==manifest["source_sha256"] for row in rows)
            assert TARGET not in FEATURES and "record_id" not in FEATURES
        assert verify_bundle(bundle)["dataset_rows"] == 1000
        tampered=Path(output)/"tampered.zip"
        with zipfile.ZipFile(tampered,"w") as z:
            z.writestr("dataset.csv",payload+b"unexpected")
            z.writestr("manifest.json",json.dumps(manifest))
        try:
            verify_bundle(tampered)
        except ValueError:
            pass
        else:
            raise AssertionError("Tampered artifact was accepted")
        tampered.unlink()
        before=set(Path(output).glob("*.zip"))
        conn=connect()
        try:
            with conn, conn.cursor() as cur:
                cur.execute("UPDATE staging_ml.ml_tumor_classification SET source_sha256='stale' WHERE record_id=1")
            try:
                export(output)
            except ValueError:
                pass
            else:
                raise AssertionError("Stale ML snapshot was published")
            assert set(Path(output).glob("*.zip"))==before
            with conn, conn.cursor() as cur:
                cur.execute("UPDATE staging_ml.ml_tumor_classification SET source_sha256=%s, age=99 WHERE record_id=1",(manifest["source_sha256"],))
            try:
                export(output)
            except ValueError:
                pass
            else:
                raise AssertionError("Altered ML feature was published")
            assert set(Path(output).glob("*.zip"))==before
        finally:
            with conn, conn.cursor() as cur:
                cur.execute("UPDATE staging_ml.ml_tumor_classification SET source_sha256=%s, age=(SELECT age FROM staging.stg_tumores WHERE record_id=1) WHERE record_id=1",(manifest["source_sha256"],))
            conn.close()
    print("PASS: bundle schema, checksums, target balance, provenance, stale and altered-data rejection, offline tamper detection")


if __name__=="__main__":
    main()
