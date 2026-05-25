# Phase 2 of the project plan: Schema profiling
#
# What this script does:
# - reads the manifest created during ingestion
# - opens each extracted CSV
# - compares each month's columns against a reference month
# - writes a schema profile JSON summary
#
# Why this matters:
# - tells us whether all months follow the same schema
# - helps decide how much standardization logic we need
# - prevents downstream load and transformation issues
#
# Main output:
# - data/manifests/schema_profile.json

from pathlib import Path
import csv
import json


MANIFEST_PATH = Path("data/manifests/tripdata_manifest.json")
OUTPUT_PATH = Path("data/manifests/schema_profile.json")


def load_manifest(manifest_path):
    with open(manifest_path, "r", encoding="utf-8") as f:
        return json.load(f)


def read_header(csv_path):
    with open(csv_path, "r", encoding="utf-8", errors="replace", newline="") as f:
        reader = csv.reader(f)
        return next(reader)


def main():
    if not MANIFEST_PATH.exists():
        raise SystemExit(f"Manifest not found: {MANIFEST_PATH}")

    manifest = load_manifest(MANIFEST_PATH)

    extracted_records = []
    for row in manifest:
        if row.get("status") == "extracted" and row.get("extracted_paths"):
            extracted_records.append(row)

    if not extracted_records:
        raise SystemExit("No extracted records found in manifest.")

    extracted_records = sorted(extracted_records, key=lambda x: x["month"])

    # Use the first CSV from the first extracted month as the reference schema
    reference_month = extracted_records[0]["month"]
    reference_path = Path(extracted_records[0]["extracted_paths"][0])  # First CSV file
    reference_columns = read_header(reference_path)

    profiles = []

    for row in extracted_records:
        month = row["month"]
        
        # Check all CSV files for this month
        for csv_path_str in row["extracted_paths"]:
            csv_path = Path(csv_path_str)
            columns = read_header(csv_path)

        # Check all CSV files for this month
        for csv_path_str in row["extracted_paths"]:
            csv_path = Path(csv_path_str)
            columns = read_header(csv_path)

            missing_columns = [col for col in reference_columns if col not in columns]
            extra_columns = [col for col in columns if col not in reference_columns]
            same_order = columns == reference_columns
            matches_reference = len(missing_columns) == 0 and len(extra_columns) == 0

            profile = {
                "month": month,
                "csv_file": csv_path.name,
                "csv_path": str(csv_path),
                "column_count": len(columns),
                "columns": columns,
                "matches_reference_schema": matches_reference,
                "same_column_order_as_reference": same_order,
                "missing_columns_vs_reference": missing_columns,
                "extra_columns_vs_reference": extra_columns
            }

            profiles.append(profile)

            match_status = "✓" if matches_reference else "✗"
            print(
                f"{month}/{csv_path.name}: {match_status} "
                f"cols={len(columns)}, "
                f"matches={matches_reference}, "
                f"same_order={same_order}"
            )

    output = {
        "reference_month": reference_month,
        "reference_columns": reference_columns,
        "profiles": profiles
    }

    OUTPUT_PATH.parent.mkdir(parents=True, exist_ok=True)
    with open(OUTPUT_PATH, "w", encoding="utf-8") as f:
        json.dump(output, f, indent=2)

    print(f"\nSchema profile written to: {OUTPUT_PATH}")


if __name__ == "__main__":
    main()