# Machine learning consumption contract

## Objective

Supply a reproducible, typed dataset for a downstream educational binary classifier that distinguishes the source labels benign (0) and malignant (1). Model training, evaluation and deployment are separate from this data engineering project.

## Versioned delivery

After a successful `dbt build`, run `python -m scripts.export_ml_dataset` from the repository root. Airflow runs the same command as its final task. It publishes an atomically replaced ZIP in `data/exports/`, named by the source CSV and exported dataset checksums. The ZIP contains `dataset.csv` and `manifest.json` (feature allowlist, target mapping, row counts, class balance, missingness and hashes). A stale checksum, missing class, invalid label or inconsistent row count prevents publication. Older exports remain available; the consumer must select a successful version, not assume the latest filesystem timestamp means a valid run. Do not publish real data or exports in GitHub.

## Independent consumer verification

Run `python -m scripts.ml_contract path/to/bundle.zip` before loading a dataset. The shared v1.1 contract checks the CSV digest, exact column order, field types, row identity, source provenance, target distribution and missing-value counts without a database. The exporter runs the same check before atomic publication and compares all candidate features and labels to staging. This detects accidental corruption and inconsistent data; a checksum is not a digital signature or proof of authenticity.

## Consumer contract

Relation: `staging_ml.ml_tumor_classification` (default dbt target naming).
Grain: one labeled source row, not necessarily one patient.

Explicit candidate feature allowlist: age, gender, smoking_history, alcohol_consumption, head_injury_history, chronic_illness, diabetes, family_history. Missing features remain null. The availability and timing of every feature still require source validation.

Target: target_malignant. The record_id and source_sha256 are metadata for traceability only and must never be used for training. Do not select all columns as predictors.

Excluded: treatment_received, survival_rate_pct, brain_tumor_present, tumor_growth_rate, MRI findings, tumor size/location, genetic risk and other variables whose acquisition timing or semantics are unclear. These exclusions are precautionary, not proof that the remaining data are leakage-free.

```python
import pandas as pd

# connection is a configured SQLAlchemy engine or compatible connection.
features = [
    "age", "gender", "smoking_history", "alcohol_consumption",
    "head_injury_history", "chronic_illness", "diabetes", "family_history",
]
data = pd.read_sql("select * from staging_ml.ml_tumor_classification", connection)
X = data[features].copy()
y = data["target_malignant"].copy()
```

Before training: validate provenance, label definitions, feature timestamps and duplicate/patient grouping; design a group-aware or temporal split if appropriate. Fit imputation, encoding and scaling on training data only, ideally with a scikit-learn Pipeline. Evaluate on an independent held-out set. Assess class imbalance and subgroup performance. The source does not establish a stable patient key; row-wise splitting alone cannot establish independence.

No claim of medical accuracy, model performance, real patient provenance or clinical suitability is made. dbt tests check structural integrity and label mapping, not clinical validity.
