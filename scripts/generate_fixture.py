"""Generate deterministic, entirely fictional records for pipeline testing."""
import argparse
import csv
from pathlib import Path

FIELDS = [
    "Age", "Gender", "Country", "Tumor_Size", "Tumor_Location", "MRI_Findings",
    "Genetic_Risk", "Smoking_History", "Alcohol_Consumption", "Radiation_Exposure",
    "Head_Injury_History", "Chronic_Illness", "Blood_Pressure", "Diabetes",
    "Tumor_Type", "Treatment_Received", "Survival_Rate(%)", "Tumor_Growth_Rate",
    "Family_History", "Symptom_Severity", "Brain_Tumor_Present",
]


def generate(path, rows):
    if rows < 1:
        raise ValueError("rows must be positive")
    path = Path(path)
    path.parent.mkdir(parents=True, exist_ok=True)
    # Exclusive creation: never overwrite the real source.
    with path.open("x", encoding="utf-8", newline="") as stream:
        writer = csv.writer(stream)
        writer.writerow(FIELDS)
        for i in range(rows):
            writer.writerow([
                20+i%65, ("male","female","other")[i%3],
                ("Spain","France","Germany")[i%3], 1+i%8/2,
                "frontal", "synthetic", i%3, "Yes" if i%2 else "No",
                "No", "low", "No", "No", "120/80", "No",
                "benign" if i%2 else "malignant", "synthetic", 90,
                "slow", "No", "mild", "Yes",
            ])


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--output", required=True, type=Path)
    parser.add_argument("--rows", type=int, default=100)
    args = parser.parse_args()
    generate(args.output, args.rows)
