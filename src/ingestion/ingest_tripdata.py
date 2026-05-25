# Phase 1 of the project plan: Ingestion and manifest
#
# What this script does:
# - reads monthly Citi Bike ZIP files from data/raw_zip
# - extracts each file into a month-level raw folder
# - captures basic metadata and CSV headers
# - writes a manifest JSON file for downstream tracking
#
# Why this matters:
# - creates a reliable raw ingestion layer
# - makes reruns safer and easier
# - prepares the data for schema profiling and standardization
#
# Main output:
# - data/raw_unzipped/<month>/
# - data/manifests/tripdata_manifest.json

from pathlib import Path
from dataclasses import dataclass, asdict
from datetime import datetime, timezone
import argparse
import csv
import hashlib
import json
import zipfile


RAW_ZIP_DIR = Path("data/raw_zip")
RAW_UNZIPPED_DIR = Path("data/raw_unzipped")
MANIFEST_PATH = Path("data/manifests/tripdata_manifest.json")


@dataclass
class ManifestRecord:
    month: str
    zip_filename: str
    zip_path: str
    csv_files: list  # List of CSV filenames found in the ZIP
    extracted_paths: list  # List of extracted file paths
    status: str
    zip_size_bytes: int
    total_extracted_size_bytes: int
    sha256: str
    columns: list  # Columns from the first CSV (assuming all have same schema)
    processed_at: str
    notes: str = None


def list_zip_files(raw_zip_dir):
    files = []

    for path in raw_zip_dir.glob("*-citibike-tripdata.zip"):
        # Keep only monthly NYC files like 202401-citibike-tripdata.zip
        if path.name[:6].isdigit():
            files.append(path)

    return sorted(files)


def get_month(zip_filename):
    return zip_filename.split("-")[0]


def calculate_sha256(file_path):
    sha = hashlib.sha256()

    with open(file_path, "rb") as f:
        while True:
            chunk = f.read(1024 * 1024)
            if not chunk:
                break
            sha.update(chunk)

    return sha.hexdigest()


def get_all_csv_files(file_names):
    """Get all CSV files from the ZIP, excluding JC files"""
    csv_files = [name for name in file_names if name.lower().endswith(".csv")]
    # Exclude Jersey City files
    non_jc_files = [name for name in csv_files if "jc-" not in name.lower()]
    return sorted(non_jc_files) if non_jc_files else sorted(csv_files)


def read_csv_header(csv_path):
    try:
        with open(csv_path, "r", encoding="utf-8", errors="replace", newline="") as f:
            reader = csv.reader(f)
            return next(reader)
    except Exception:
        return None


def load_manifest(manifest_path):
    if not manifest_path.exists():
        return {}

    with open(manifest_path, "r", encoding="utf-8") as f:
        data = json.load(f)

    manifest = {}
    for item in data:
        manifest[item["month"]] = ManifestRecord(**item)

    return manifest


def save_manifest(manifest_path, manifest):
    manifest_path.parent.mkdir(parents=True, exist_ok=True)

    rows = []
    for record in manifest.values():
        rows.append(asdict(record))

    rows = sorted(rows, key=lambda x: x["month"])

    with open(manifest_path, "w", encoding="utf-8") as f:
        json.dump(rows, f, indent=2)


def process_one_zip(zip_path, output_dir, old_record=None, force=False, dry_run=False):
    month = get_month(zip_path.name)
    processed_at = datetime.now(timezone.utc).isoformat(timespec="seconds")
    zip_size = zip_path.stat().st_size

    # Skip already extracted months unless we explicitly force a rerun
    if old_record and old_record.status == "extracted" and not force:
        return ManifestRecord(
            month=old_record.month,
            zip_filename=old_record.zip_filename,
            zip_path=old_record.zip_path,
            csv_files=old_record.csv_files,
            extracted_paths=old_record.extracted_paths,
            status=old_record.status,
            zip_size_bytes=old_record.zip_size_bytes,
            total_extracted_size_bytes=old_record.total_extracted_size_bytes,
            sha256=old_record.sha256,
            columns=old_record.columns,
            processed_at=processed_at,
            notes="skipped-existing"
        )

    if dry_run:
        return ManifestRecord(
            month=month,
            zip_filename=zip_path.name,
            zip_path=str(zip_path),
            csv_files=[],
            extracted_paths=[],
            status="dry-run",
            zip_size_bytes=zip_size,
            total_extracted_size_bytes=0,
            sha256=None,
            columns=None,
            processed_at=processed_at,
            notes="dry-run"
        )

    csv_files = []
    extracted_paths = []
    total_size = 0
    columns = None
    notes = None

    try:
        with zipfile.ZipFile(zip_path) as z:
            csv_files = get_all_csv_files(z.namelist())

            if not csv_files:
                return ManifestRecord(
                    month=month,
                    zip_filename=zip_path.name,
                    zip_path=str(zip_path),
                    csv_files=[],
                    extracted_paths=[],
                    status="no-csv-found",
                    zip_size_bytes=zip_size,
                    total_extracted_size_bytes=0,
                    sha256=None,
                    columns=None,
                    processed_at=processed_at,
                    notes="no csv inside zip"
                )

            output_dir.mkdir(parents=True, exist_ok=True)
            
            # Extract all CSV files
            for csv_filename in csv_files:
                extracted_path = output_dir / Path(csv_filename).name

                if extracted_path.exists() and not force:
                    notes = "skipped-existing-csv" if not notes else notes
                else:
                    z.extract(csv_filename, path=output_dir)

                    # If the ZIP contains nested folders, move the CSV to the month folder root
                    nested_path = output_dir / csv_filename
                    if nested_path.exists() and nested_path != extracted_path:
                        nested_path.replace(extracted_path)

                if extracted_path.exists():
                    total_size += extracted_path.stat().st_size
                    extracted_paths.append(str(extracted_path))
                    
                    # Read columns from first CSV file only
                    if columns is None:
                        columns = read_csv_header(extracted_path)

        sha256 = calculate_sha256(zip_path)
        status = "extracted" if extracted_paths else "missing-extracted"

        return ManifestRecord(
            month=month,
            zip_filename=zip_path.name,
            zip_path=str(zip_path),
            csv_files=csv_files,
            extracted_paths=extracted_paths,
            status=status,
            zip_size_bytes=zip_size,
            total_extracted_size_bytes=total_size,
            sha256=sha256,
            columns=columns,
            processed_at=processed_at,
            notes=notes
        )

    except Exception as e:
        return ManifestRecord(
            month=month,
            zip_filename=zip_path.name,
            zip_path=str(zip_path),
            csv_files=csv_files,
            extracted_paths=extracted_paths,
            status="error",
            zip_size_bytes=zip_size,
            total_extracted_size_bytes=total_size,
            sha256=None,
            columns=columns,
            processed_at=processed_at,
            notes=str(e)
        )


def main():
    parser = argparse.ArgumentParser(description="Extract Citi Bike ZIP files and update manifest")
    parser.add_argument("--raw-zip-dir", default=str(RAW_ZIP_DIR))
    parser.add_argument("--raw-unzipped-dir", default=str(RAW_UNZIPPED_DIR))
    parser.add_argument("--manifest", default=str(MANIFEST_PATH))
    parser.add_argument("--force", action="store_true")
    parser.add_argument("--dry-run", action="store_true")
    args = parser.parse_args()

    raw_zip_dir = Path(args.raw_zip_dir)
    raw_unzipped_dir = Path(args.raw_unzipped_dir)
    manifest_path = Path(args.manifest)

    zip_files = list_zip_files(raw_zip_dir)
    if not zip_files:
        raise SystemExit(f"No ZIP files found in {raw_zip_dir}")

    manifest = load_manifest(manifest_path)
    updated_manifest = dict(manifest)

    for zip_path in zip_files:
        month = get_month(zip_path.name)
        month_output_dir = raw_unzipped_dir / month

        record = process_one_zip(
            zip_path=zip_path,
            output_dir=month_output_dir,
            old_record=manifest.get(month),
            force=args.force,
            dry_run=args.dry_run
        )

        updated_manifest[month] = record
        print(f"{month}: {record.status}")

    save_manifest(manifest_path, updated_manifest)

    summary = {}
    for record in updated_manifest.values():
        summary[record.status] = summary.get(record.status, 0) + 1

    print("\nSummary:")
    for status in sorted(summary):
        print(f"  {status}: {summary[status]}")

    print(f"\nManifest updated: {manifest_path}")


if __name__ == "__main__":
    main()