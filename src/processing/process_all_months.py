# Phase 3 of the project plan: Full monthly batch processing
#
# What this script does:
# - reads the ingestion manifest
# - finds all months that were successfully extracted
# - runs the standardization step for each month
# - skips already processed months unless overwrite is requested
#
# Why this matters:
# - turns the one-month validation into a full historical batch run
# - creates the complete processed layer for downstream warehouse loading
# - keeps monthly processing modular and rerunnable
#
# Main output:
# - data/processed_parquet/<month>/ for all processed months

from pathlib import Path
import argparse
import json
import subprocess
import sys


MANIFEST_PATH = Path("data/manifests/tripdata_manifest.json")
PROCESSED_DIR = Path("data/processed_parquet")
STANDARDIZE_SCRIPT = Path("src/processing/standardize_tripdata.py")


def load_manifest(manifest_path):
    if not manifest_path.exists():
        raise SystemExit(f"Manifest not found: {manifest_path}")

    with open(manifest_path, "r", encoding="utf-8") as f:
        return json.load(f)


def get_extracted_months(manifest_rows):
    months = []

    for row in manifest_rows:
        if row.get("status") == "extracted":
            months.append(row["month"])

    return sorted(months)


def is_month_processed(month, processed_dir):
    month_path = processed_dir / month
    if not month_path.exists():
        return False

    parquet_files = list(month_path.glob("*.parquet"))
    return len(parquet_files) > 0


def main():
    parser = argparse.ArgumentParser(description="Run standardization for all extracted months")
    parser.add_argument("--manifest", default=str(MANIFEST_PATH))
    parser.add_argument("--processed-dir", default=str(PROCESSED_DIR))
    parser.add_argument("--overwrite", action="store_true")
    args = parser.parse_args()

    manifest_path = Path(args.manifest)
    processed_dir = Path(args.processed_dir)

    manifest_rows = load_manifest(manifest_path)
    months = get_extracted_months(manifest_rows)

    if not months:
        raise SystemExit("No extracted months found in manifest.")

    print(f"Found {len(months)} extracted months to process")

    for month in months:
        if is_month_processed(month, processed_dir) and not args.overwrite:
            print(f"Skipping {month}: processed output already exists")
            continue

        cmd = [
            sys.executable,
            str(STANDARDIZE_SCRIPT),
            "--month",
            month,
        ]

        if args.overwrite:
            cmd.append("--overwrite")

        print(f"\nProcessing month {month} ...")
        result = subprocess.run(cmd)

        if result.returncode != 0:
            print(f"Processing failed for {month}")
            raise SystemExit(result.returncode)

    print("\nAll requested months processed.")


if __name__ == "__main__":
    main()