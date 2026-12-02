import csv
import sys
from pathlib import Path
from collections import defaultdict

# =========================================================
# CONFIGURATION
# =========================================================

BASE_DIR = Path(__file__).resolve().parents[2]

BATCH_ID = sys.argv[1] if len(sys.argv) > 1 else None

if BATCH_ID:
    SOURCE_DIR = BASE_DIR / "data" / "landing" / BATCH_ID
else:
    SOURCE_DIR = BASE_DIR / "data" / "source"

DATASETS = {
    "customers": {
        "file": "customers.csv",
        "columns": [
            "customer_id", "customer_name", "email",
            "city", "state", "signup_date"
        ],
        "primary_key": "customer_id",
        "required_fields": [
            "customer_id", "customer_name", "email"
        ]
    },
    "products": {
        "file": "products.csv",
        "columns": [
            "product_id", "product_name", "category",
            "unit_price", "product_status"
        ],
        "primary_key": "product_id",
        "required_fields": [
            "product_id", "product_name", "category",
            "unit_price"
        ]
    },
    "orders": {
        "file": "orders.csv",
        "columns": [
            "order_id", "customer_id", "order_date",
            "order_status", "city", "state"
        ],
        "primary_key": "order_id",
        "required_fields": [
            "order_id", "customer_id", "order_date",
            "order_status"
        ]
    },
    "order_items": {
        "file": "order_items.csv",
        "columns": [
            "order_item_id", "order_id", "product_id",
            "quantity", "unit_price", "discount"
        ],
        "primary_key": "order_item_id",
        "required_fields": [
            "order_item_id", "order_id", "product_id",
            "quantity", "unit_price"
        ]
    },
    "payments": {
        "file": "payments.csv",
        "columns": [
            "payment_id", "order_id", "payment_date",
            "payment_method", "payment_amount",
            "payment_status"
        ],
        "primary_key": "payment_id",
        "required_fields": [
            "payment_id", "order_id", "payment_amount",
            "payment_status"
        ]
    },
    "returns": {
        "file": "returns.csv",
        "columns": [
            "return_id", "order_item_id", "return_date",
            "return_quantity", "refund_amount"
        ],
        "primary_key": "return_id",
        "required_fields": [
            "return_id", "order_item_id",
            "return_quantity", "refund_amount"
        ]
    }
}


# =========================================================
# VALIDATION UTILITIES
# =========================================================

def validate_dataset(dataset_name, config):

    file_path = SOURCE_DIR / config["file"]

    print(f"\nValidating {dataset_name}...")

    if not file_path.exists():
        print(f"FAIL: File does not exist - {file_path}")
        return None

    row_count = 0
    null_counts = defaultdict(int)
    duplicate_count = 0
    primary_key_values = set()

    expected_columns = config["columns"]
    primary_key = config["primary_key"]
    required_fields = config["required_fields"]

    # -----------------------------------------------------
    # READ CSV
    # -----------------------------------------------------

    with open(file_path, "r", newline="", encoding="utf-8") as file:

        reader = csv.DictReader(file)
        actual_columns = reader.fieldnames

        # Schema validation
        if actual_columns != expected_columns:

            print("FAIL: Schema mismatch")
            print(f"Expected: {expected_columns}")
            print(f"Actual  : {actual_columns}")

            return None

        else:
            print("PASS: Schema validation")

        # -------------------------------------------------
        # ROW LEVEL VALIDATION
        # -------------------------------------------------

        for row in reader:

            row_count += 1

            # Required field validation
            for field in required_fields:

                if row[field] is None or row[field].strip() == "":
                    null_counts[field] += 1

            # Primary key validation
            key = row[primary_key]

            if key in primary_key_values:
                duplicate_count += 1

            primary_key_values.add(key)

    # -----------------------------------------------------
    # REPORT
    # -----------------------------------------------------

    print(f"Records processed : {row_count:,}")
    print(f"Duplicate PKs    : {duplicate_count:,}")

    if null_counts:

        print("FAIL: NULL values found")

        for field, count in null_counts.items():
            print(f"  {field}: {count}")

    else:
        print("PASS: Required fields contain no NULLs")

    if duplicate_count > 0:
        print("FAIL: Duplicate primary keys found")
    else:
        print("PASS: No duplicate primary keys")

    # -----------------------------------------------------
    # DATASET STATUS
    # -----------------------------------------------------

    dataset_status = "PASS"

    if null_counts or duplicate_count > 0:
        dataset_status = "FAIL"

    print(f"Dataset status  : {dataset_status}")

    return {
        "dataset": dataset_name,
        "row_count": row_count,
        "duplicate_count": duplicate_count,
        "null_counts": dict(null_counts),
        "primary_keys": primary_key_values,
        "status": dataset_status
    }


# =========================================================
# MAIN EXECUTION
# =========================================================

def main():

    print("=" * 60)
    print("RETAILPULSE SOURCE DATA VALIDATION")
    print("=" * 60)

    results = {}

    for dataset_name, config in DATASETS.items():

        results[dataset_name] = validate_dataset(
            dataset_name, config
        )

    print("\n" + "=" * 60)
    print("VALIDATION SUMMARY")
    print("=" * 60)

    passed = 0
    failed = 0

    for name, result in results.items():

        if result is None or result["status"] == "FAIL":
            failed += 1
            print(f"{name}: FAIL")

        else:
            passed += 1
            print(
                f"{name}: PASS | "
                f"{result['row_count']:,} records | "
                f"{result['duplicate_count']} duplicate PKs"
            )

    print("\n" + "=" * 60)
    print(f"Datasets passed : {passed}")
    print(f"Datasets failed : {failed}")

    if failed > 0:
        print("OVERALL STATUS : FAIL")
        print("Source validation failed.")
        return 1

    print("OVERALL STATUS : PASS")
    print("Source validation completed successfully.")

    return 0


if __name__ == "__main__":
    raise SystemExit(main())