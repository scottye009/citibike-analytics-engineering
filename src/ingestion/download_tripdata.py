from pathlib import Path
import requests
import time
import sys

BASE_URL = "https://s3.amazonaws.com/tripdata"
FILES = [
    "202401-citibike-tripdata.zip",
    "202402-citibike-tripdata.zip",
    "202403-citibike-tripdata.zip",
    "202404-citibike-tripdata.zip",
    "202405-citibike-tripdata.zip",
    "202406-citibike-tripdata.zip",
    "202407-citibike-tripdata.zip",
    "202408-citibike-tripdata.zip",
    "202409-citibike-tripdata.zip",
    "202410-citibike-tripdata.zip",
    "202411-citibike-tripdata.zip",
    "202412-citibike-tripdata.zip",
    "202501-citibike-tripdata.zip",
    "202502-citibike-tripdata.zip",
    "202503-citibike-tripdata.zip",
    "202504-citibike-tripdata.zip",
    "202505-citibike-tripdata.zip",
    "202506-citibike-tripdata.zip",
    "202507-citibike-tripdata.zip",
    "202508-citibike-tripdata.zip",
    "202509-citibike-tripdata.zip",
    "202510-citibike-tripdata.zip",
    "202511-citibike-tripdata.zip",
    "202512-citibike-tripdata.zip",
    "202601-citibike-tripdata.zip",
    "202602-citibike-tripdata.zip",
    "202603-citibike-tripdata.zip",
]

OUT_DIR = Path("data/raw_zip")
OUT_DIR.mkdir(parents=True, exist_ok=True)


def format_size(num_bytes: float) -> str:
    mb = num_bytes / (1024 * 1024)
    gb = num_bytes / (1024 * 1024 * 1024)
    return f"{gb:.2f} GB" if gb >= 1 else f"{mb:.2f} MB"


def print_progress(
    filename: str,
    downloaded: int,
    total_size: int | None,
    start_time: float,
    prefix: str = ""
) -> None:
    elapsed = max(time.time() - start_time, 1e-6)
    speed = downloaded / elapsed  # bytes/sec
    speed_mb = speed / (1024 * 1024)

    if total_size and total_size > 0:
        percent = downloaded / total_size * 100
        bar_len = 30
        filled = int(bar_len * downloaded / total_size)
        bar = "=" * filled + "-" * (bar_len - filled)

        msg = (
            f"\r{prefix}[{bar}] "
            f"{percent:6.2f}% | "
            f"{format_size(downloaded)} / {format_size(total_size)} | "
            f"{speed_mb:6.2f} MB/s | "
            f"{elapsed:6.1f}s"
        )
    else:
        msg = (
            f"\r{prefix}{format_size(downloaded)} downloaded | "
            f"{speed_mb:6.2f} MB/s | "
            f"{elapsed:6.1f}s"
        )

    sys.stdout.write(msg)
    sys.stdout.flush()


def download_file(filename: str, file_index: int, total_files: int) -> None:
    url = f"{BASE_URL}/{filename}"
    output_path = OUT_DIR / filename

    if output_path.exists():
        existing_size = output_path.stat().st_size
        print(
            f"[{file_index}/{total_files}] Skipping existing file: "
            f"{filename} ({format_size(existing_size)})"
        )
        return

    print(f"\n[{file_index}/{total_files}] Downloading {filename}")
    print(f"URL: {url}")

    start_time = time.time()
    chunk_size = 1024 * 1024  # 1 MB

    try:
        with requests.get(url, stream=True, timeout=120) as response:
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
                        print_progress(
                            filename=filename,
                            downloaded=downloaded,
                            total_size=total_size,
                            start_time=start_time,
                            prefix="Progress: "
                        )

        elapsed = time.time() - start_time
        print()  # newline after progress bar
        print(
            f"Finished: {filename} | "
            f"Saved to {output_path} | "
            f"Final size: {format_size(output_path.stat().st_size)} | "
            f"Time: {elapsed:.1f}s"
        )

    except Exception as e:
        print(f"\nError downloading {filename}: {e}")
        if output_path.exists():
            output_path.unlink()
        raise


if __name__ == "__main__":
    total_files = len(FILES)
    print(f"Starting download of {total_files} files...")
    print(f"Output directory: {OUT_DIR.resolve()}")

    for i, file in enumerate(FILES, start=1):
        download_file(file, i, total_files)

    print("\nAll downloads complete.")