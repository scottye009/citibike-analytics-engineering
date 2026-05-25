from pathlib import Path
import argparse
import re
import sys
import time

import requests


BASE_URL = "https://s3.amazonaws.com/tripdata"
RAW_ZIP_DIR = Path("data/raw_zip")


def validate_month(month: str) -> str:
    if not re.fullmatch(r"\d{6}", month):
        raise SystemExit("Month must be in YYYYMM format, for example 202604.")

    year = int(month[:4])
    month_num = int(month[4:])

    if month_num < 1 or month_num > 12:
        raise SystemExit("Month must have a valid MM value between 01 and 12.")

    if year < 2020 or year > 2100:
        raise SystemExit("Year looks invalid. Please use a month like 202604.")

    return month


def format_size(num_bytes: float) -> str:
    mb = num_bytes / (1024 * 1024)
    gb = num_bytes / (1024 * 1024 * 1024)
    return f"{gb:.2f} GB" if gb >= 1 else f"{mb:.2f} MB"


def print_progress(downloaded: int, total_size: int | None, start_time: float) -> None:
    elapsed = max(time.time() - start_time, 1e-6)
    speed = downloaded / elapsed
    speed_mb = speed / (1024 * 1024)

    if total_size:
        percent = downloaded / total_size * 100
        bar_len = 30
        filled = int(bar_len * downloaded / total_size)
        bar = "=" * filled + "-" * (bar_len - filled)

        msg = (
            f"\rProgress: [{bar}] "
            f"{percent:6.2f}% | "
            f"{format_size(downloaded)} / {format_size(total_size)} | "
            f"{speed_mb:6.2f} MB/s | "
            f"{elapsed:6.1f}s"
        )
    else:
        msg = (
            f"\rProgress: {format_size(downloaded)} downloaded | "
            f"{speed_mb:6.2f} MB/s | "
            f"{elapsed:6.1f}s"
        )

    sys.stdout.write(msg)
    sys.stdout.flush()


def download_month(month: str, raw_zip_dir: Path, force: bool = False) -> Path:
    filename = f"{month}-citibike-tripdata.zip"
    url = f"{BASE_URL}/{filename}"
    output_path = raw_zip_dir / filename

    raw_zip_dir.mkdir(parents=True, exist_ok=True)

    if output_path.exists() and not force:
        print(
            f"Skipping download because file already exists: "
            f"{output_path} ({format_size(output_path.stat().st_size)})"
        )
        return output_path

    if output_path.exists() and force:
        print(f"Force enabled. Removing existing file: {output_path}")
        output_path.unlink()

    print(f"Downloading monthly Citi Bike file: {filename}")
    print(f"URL: {url}")
    print(f"Output: {output_path}")

    start_time = time.time()
    chunk_size = 1024 * 1024

    try:
        with requests.get(url, stream=True, timeout=120) as response:
            if response.status_code == 404:
                raise SystemExit(
                    f"File not found on Citi Bike S3: {url}\n"
                    f"This usually means the month has not been published yet."
                )

            response.raise_for_status()

            total_size_header = response.headers.get("content-length")
            total_size = int(total_size_header) if total_size_header else None

            if total_size:
                print(f"Expected size: {format_size(total_size)}")
            else:
                print("Expected size: unknown")

            downloaded = 0

            with open(output_path, "wb") as f:
                for chunk in response.iter_content(chunk_size=chunk_size):
                    if chunk:
                        f.write(chunk)
                        downloaded += len(chunk)
                        print_progress(downloaded, total_size, start_time)

        print()
        print(
            f"Finished download: {filename} | "
            f"Final size: {format_size(output_path.stat().st_size)}"
        )

        return output_path

    except Exception:
        if output_path.exists():
            print(f"\nDownload failed. Removing partial file: {output_path}")
            output_path.unlink()
        raise


def main():
    parser = argparse.ArgumentParser(
        description="Download one monthly NYC Citi Bike tripdata ZIP file if missing."
    )
    parser.add_argument(
        "--month",
        required=True,
        help="Month to download in YYYYMM format, for example 202604.",
    )
    parser.add_argument(
        "--raw-zip-dir",
        default=str(RAW_ZIP_DIR),
        help="Directory where monthly ZIP files are stored.",
    )
    parser.add_argument(
        "--force",
        action="store_true",
        help="Redownload the file even if it already exists.",
    )

    args = parser.parse_args()

    month = validate_month(args.month)
    raw_zip_dir = Path(args.raw_zip_dir)

    download_month(month=month, raw_zip_dir=raw_zip_dir, force=args.force)


if __name__ == "__main__":
    main()