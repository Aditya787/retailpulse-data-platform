
import csv
import json
import shutil
import time
import sys
from datetime import datetime, timezone
from pathlib import Path

# =========================================================
# CONFIGURATION
# =========================================================

BASE_DIR = Path(__file__).resolve().parents[2]

SOURCE_DIR = BASE_DIR / "data" / "source"
LANDING_DIR = BASE_DIR / "data" / "landing"
AUDIT_DIR = BASE_DIR / "logs" / "ingestion"

FILES = [
    "customers.csv",
    "products.csv",
    "orders.csv",
    "order_items.csv",
    "payments.csv",
    "returns.csv"
]


# =========================================================
# UTILITIES
# =========================================================

def generate_batch_id():
    return datetime.now().strftime("batch_%Y%m%d_%H%M%S")


def count_records(file_path):

    with open(file_path, "r", newline="", encoding="utf-8") as f:
        reader = csv.reader(f)

        # Skip header
        next(reader, None)

        return sum(1 for _ in reader)


def append_audit_log(records):

    AUDIT_DIR.mkdir(parents=True, exist_ok=True)

    audit_file = AUDIT_DIR / "ingestion_audit.csv"

    columns = [
        "batch_id",
        "file_name",
        "record_count",
        "file_size_bytes",
        "ingestion_timestamp",
        "status",
        "duration_seconds",
        "error_message"
    ]

    file_exists = audit_file.exists()

    with open(audit_file, "a", newline="", encoding="utf-8") as f:

        writer = csv.DictWriter(f, fieldnames=columns)

        if not file_exists:
            writer.writeheader()

        writer.writerows(records)


# =========================================================
# INGESTION
# =========================================================

def run_ingestion(batch_id=None):

    batch_id = batch_id or generate_batch_id()

    batch_dir = LANDING_DIR / batch_id

    batch_dir.mkdir(parents=True, exist_ok=False)

    ingestion_timestamp = datetime.now(timezone.utc).isoformat()

    print("=" * 65)
    print("RETAILPULSE INGESTION")
    print("=" * 65)
    print(f"Batch ID: {batch_id}")
    print(f"Started : {ingestion_timestamp}")

    manifest = {
        "batch_id": batch_id,
        "ingestion_timestamp": ingestion_timestamp,
        "status": "STARTED",
        "files": []
    }

    audit_records = []

    total_records = 0
    start_time = time.perf_counter()

    try:

        for filename in FILES:

            source_file = SOURCE_DIR / filename
            target_file = batch_dir / filename

            file_start = time.perf_counter()

            print(f"\nIngesting {filename}...")

            if not source_file.exists():
                raise FileNotFoundError(
                    f"Source file missing: {source_file}"
                )

            # Copy source file to landing zone
            shutil.copy2(source_file, target_file)

            # Count records in copied file
            record_count = count_records(target_file)

            file_size = target_file.stat().st_size

            file_duration = round(
                time.perf_counter() - file_start, 2
            )

            total_records += record_count

            file_metadata = {
                "file_name": filename,
                "record_count": record_count,
                "file_size_bytes": file_size,
                "status": "SUCCESS",
                "duration_seconds": file_duration
            }

            manifest["files"].append(file_metadata)

            audit_records.append({
                "batch_id": batch_id,
                "file_name": filename,
                "record_count": record_count,
                "file_size_bytes": file_size,
                "ingestion_timestamp": ingestion_timestamp,
                "status": "SUCCESS",
                "duration_seconds": file_duration,
                "error_message": ""
            })

            print(
                f"SUCCESS | {record_count:,} records | "
                f"{file_size:,} bytes | {file_duration}s"
            )

        manifest["status"] = "SUCCESS"

    except Exception as e:

        manifest["status"] = "FAILED"
        manifest["error_message"] = str(e)

        print(f"\nINGESTION FAILED: {e}")

    finally:

        total_duration = round(
            time.perf_counter() - start_time, 2
        )

        manifest["total_records"] = total_records
        manifest["total_duration_seconds"] = total_duration
        manifest["completed_timestamp"] = (
            datetime.now(timezone.utc).isoformat()
        )

        # Save batch manifest
        manifest_file = batch_dir / "manifest.json"

        with open(manifest_file, "w", encoding="utf-8") as f:
            json.dump(manifest, f, indent=4)

        # Save audit records
        append_audit_log(audit_records)

        print("\n" + "=" * 65)
        print(f"Batch status : {manifest['status']}")
        print(f"Total records: {total_records:,}")
        print(f"Duration     : {total_duration} seconds")
        print(f"Batch path  : {batch_dir}")
        print(f"Manifest    : {manifest_file}")
        print("=" * 65)

    return manifest


# =========================================================
# ENTRY POINT
# =========================================================

if __name__ == "__main__":
    batch_id = sys.argv[1] if len(sys.argv) > 1 else None
    manifest = run_ingestion(batch_id)

    if manifest["status"] != "SUCCESS":
        sys.exit(1)

    sys.exit(0)
