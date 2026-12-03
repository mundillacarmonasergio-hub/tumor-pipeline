"""Shared, versioned schema and offline integrity checks for ML bundles.

No database access is needed to validate a published artifact.
"""
import csv
import hashlib
import io
import json
import re
import zipfile
from collections import Counter

VERSION = "1.1"
FEATURE_TYPES = {
    "age": "integer",
    "gender": "category",
    "smoking_history": "boolean",
    "alcohol_consumption": "boolean",
    "head_injury_history": "boolean",
    "chronic_illness": "boolean",
    "diabetes": "boolean",
    "family_history": "boolean",
}
FEATURES = tuple(FEATURE_TYPES)
TARGET = "target_malignant"
METADATA = ("record_id", "source_sha256")
COLUMNS = METADATA + FEATURES + (TARGET,)
TARGET_MAPPING = {"0": "benign", "1": "malignant"}


def require(condition, message):
    if not condition:
        raise ValueError(message)


def verify_bundle(path):
    """Check integrity, schema, typed values and manifest counts in bounded memory."""
    with zipfile.ZipFile(path) as archive:
        require(sorted(archive.namelist()) == ["dataset.csv", "manifest.json"],
                "Unexpected archive members")
        manifest = json.loads(archive.read("manifest.json"))
        require(manifest["contract_version"] == VERSION, "Unsupported contract version")
        require(manifest["features"] == list(FEATURES) and
                manifest["feature_types"] == FEATURE_TYPES and
                manifest["target"] == TARGET and
                manifest["target_mapping"] == TARGET_MAPPING and
                manifest["metadata"] == list(METADATA), "Incompatible ML schema")
        digest = hashlib.sha256()
        with archive.open("dataset.csv") as stream:
            for chunk in iter(lambda: stream.read(1024 * 1024), b""):
                digest.update(chunk)
        require(digest.hexdigest() == manifest["dataset_sha256"], "Dataset checksum mismatch")
        source = manifest["source_sha256"]
        require(isinstance(source, str) and re.fullmatch(r"[a-f0-9]{64}", source),
                "Invalid source checksum")
        classes = Counter()
        missing = dict.fromkeys(FEATURES, 0)
        rows = 0
        previous_id = 0
        with archive.open("dataset.csv") as binary:
            with io.TextIOWrapper(binary, encoding="utf-8", newline="") as stream:
                reader = csv.reader(stream)
                require(tuple(next(reader, ())) == COLUMNS, "Unexpected CSV header")
                for values in reader:
                    require(len(values) == len(COLUMNS), "Unexpected row width")
                    row = dict(zip(COLUMNS, values))
                    identity = int(row["record_id"])
                    require(identity > previous_id, "Unordered or duplicate record ID")
                    previous_id = identity
                    require(row["source_sha256"] == source, "Mixed source snapshots")
                    require(row[TARGET] in TARGET_MAPPING, "Invalid binary target")
                    classes[row[TARGET]] += 1
                    for feature, kind in FEATURE_TYPES.items():
                        value = row[feature]
                        if value == "":
                            missing[feature] += 1
                        elif kind == "integer":
                            require(0 <= int(value) <= 120, "Invalid age")
                        elif kind == "boolean":
                            require(value in {"t", "f", "true", "false"}, "Invalid boolean")
                        elif kind == "category":
                            require(value in {"male", "female", "other"}, "Invalid gender category")
                    rows += 1
        require(set(classes) == set(TARGET_MAPPING), "Both classes must be represented")
        require(rows == manifest["dataset_rows"] and dict(classes) == manifest["class_counts"]
                and missing == manifest["missing_feature_counts"], "Manifest counts do not reconcile")
        require(manifest["source_rows"] == rows + manifest["excluded_rows"]
                and manifest["excluded_rows"] >= 0 and previous_id <= manifest["source_rows"],
                "Invalid source reconciliation")
        return manifest


if __name__ == "__main__":
    import argparse
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("bundle")
    args = parser.parse_args()
    result = verify_bundle(args.bundle)
    print(json.dumps({"status": "verified", "rows": result["dataset_rows"],
                      "sha256": result["dataset_sha256"]}, indent=2))
