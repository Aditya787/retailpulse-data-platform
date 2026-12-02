
import csv
import json
import sys
from pathlib import Path
from datetime import datetime, timezone

BASE_DIR = Path(__file__).resolve().parents[2]

BATCH_NAME = sys.argv[1] if len(sys.argv) > 1 else "batch_001"

INPUT_DIR = BASE_DIR / "data" / "landing" / BATCH_NAME
VALID_DIR = BASE_DIR / "data" / "processed" / BATCH_NAME
QUARANTINE_DIR = BASE_DIR / "data" / "quarantine" / BATCH_NAME
REPORT_DIR = BASE_DIR / "logs" / "quality"

VALID_DIR.mkdir(parents=True, exist_ok=True)
QUARANTINE_DIR.mkdir(parents=True, exist_ok=True)
REPORT_DIR.mkdir(parents=True, exist_ok=True)

PAYMENT_STATUSES = {"Success", "Failed", "Pending"}

SCHEMAS = {
    "customers": {
        "file": "customers.csv",
        "pk": "customer_id",
        "required": [
            "customer_id", "customer_name", "email",
            "city", "state", "signup_date"
        ]
    },
    "products": {
        "file": "products.csv",
        "pk": "product_id",
        "required": [
            "product_id", "product_name", "category",
            "unit_price", "product_status"
        ]
    },
    "orders": {
        "file": "orders.csv",
        "pk": "order_id",
        "required": [
            "order_id", "customer_id", "order_date",
            "order_status", "city", "state"
        ]
    },
    "order_items": {
        "file": "order_items.csv",
        "pk": "order_item_id",
        "required": [
            "order_item_id", "order_id", "product_id",
            "quantity", "unit_price", "discount"
        ]
    },
    "payments": {
        "file": "payments.csv",
        "pk": "payment_id",
        "required": [
            "payment_id", "order_id", "payment_date",
            "payment_method", "payment_amount", "payment_status"
        ]
    },
    "returns": {
        "file": "returns.csv",
        "pk": "return_id",
        "required": [
            "return_id", "order_item_id", "return_date",
            "return_quantity", "refund_amount"
        ]
    }
}


def load_keys(file_name, column):
    keys = set()
    path = INPUT_DIR / file_name

    with open(path, "r", newline="", encoding="utf-8") as f:
        reader = csv.DictReader(f)

        for row in reader:
            value = row.get(column, "").strip()

            if value:
                keys.add(value)

    print(f"Loaded {len(keys):,} keys from {file_name}")
    return keys


def validate_record(dataset, row, reference_keys):
    errors = []

    # Required field validation
    for column in SCHEMAS[dataset]["required"]:
        if not row.get(column, "").strip():
            errors.append(f"MISSING_{column.upper()}")

    # Numeric validations
    try:
        if dataset == "products":
            price = float(row["unit_price"])

            if price <= 0:
                errors.append("INVALID_PRODUCT_PRICE")

            if not row["category"].strip():
                errors.append("MISSING_CATEGORY")

    except (ValueError, KeyError):
        if dataset == "products":
            errors.append("INVALID_PRODUCT_PRICE_FORMAT")

    if dataset == "orders":
        if row.get("customer_id") not in reference_keys["customers"]:
            errors.append("INVALID_CUSTOMER_ID")

    if dataset == "order_items":
        if row.get("order_id") not in reference_keys["orders"]:
            errors.append("INVALID_ORDER_ID")

        if row.get("product_id") not in reference_keys["products"]:
            errors.append("INVALID_PRODUCT_ID")

        try:
            quantity = int(row["quantity"])

            if quantity <= 0:
                errors.append("INVALID_QUANTITY")

        except (ValueError, KeyError):
            errors.append("INVALID_QUANTITY_FORMAT")

        try:
            price = float(row["unit_price"])

            if price <= 0:
                errors.append("INVALID_UNIT_PRICE")

        except (ValueError, KeyError):
            errors.append("INVALID_UNIT_PRICE_FORMAT")

        try:
            discount = float(row["discount"])

            if discount < 0 or discount > 1:
                errors.append("INVALID_DISCOUNT")

        except (ValueError, KeyError):
            errors.append("INVALID_DISCOUNT_FORMAT")

    if dataset == "payments":
        if row.get("order_id") not in reference_keys["orders"]:
            errors.append("INVALID_ORDER_ID")

        if row.get("payment_status") not in PAYMENT_STATUSES:
            errors.append("INVALID_PAYMENT_STATUS")

        try:
            amount = float(row["payment_amount"])

            if amount < 0:
                errors.append("INVALID_PAYMENT_AMOUNT")

        except (ValueError, KeyError):
            errors.append("INVALID_PAYMENT_AMOUNT_FORMAT")

    if dataset == "returns":
        if row.get("order_item_id") not in reference_keys["order_items"]:
            errors.append("INVALID_ORDER_ITEM_ID")

        try:
            quantity = int(row["return_quantity"])

            if quantity <= 0:
                errors.append("INVALID_RETURN_QUANTITY")

        except (ValueError, KeyError):
            errors.append("INVALID_RETURN_QUANTITY_FORMAT")

        try:
            amount = float(row["refund_amount"])

            if amount < 0:
                errors.append("INVALID_REFUND_AMOUNT")

        except (ValueError, KeyError):
            errors.append("INVALID_REFUND_AMOUNT_FORMAT")

    return errors


def process_dataset(dataset, reference_keys):
    config = SCHEMAS[dataset]

    input_file = INPUT_DIR / config["file"]
    valid_file = VALID_DIR / config["file"]
    quarantine_file = QUARANTINE_DIR / config["file"]

    primary_key = config["pk"]

    total = 0
    valid_count = 0
    rejected_count = 0
    duplicate_count = 0

    seen_primary_keys = set()
    error_summary = {}

    with open(input_file, "r", newline="", encoding="utf-8") as source:

        reader = csv.DictReader(source)
        fieldnames = reader.fieldnames

        with open(valid_file, "w", newline="", encoding="utf-8") as valid_output, \
             open(quarantine_file, "w", newline="", encoding="utf-8") as rejected_output:

            valid_writer = csv.DictWriter(
                valid_output,
                fieldnames=fieldnames
            )

            rejected_writer = csv.DictWriter(
                rejected_output,
                fieldnames=fieldnames + ["quality_errors"]
            )

            valid_writer.writeheader()
            rejected_writer.writeheader()

            for row in reader:
                total += 1
                errors = validate_record(dataset, row, reference_keys)

                pk_value = row.get(primary_key, "").strip()

                if pk_value in seen_primary_keys:
                    errors.append("DUPLICATE_PRIMARY_KEY")
                    duplicate_count += 1

                if pk_value:
                    seen_primary_keys.add(pk_value)

                if errors:
                    rejected_count += 1

                    for error in set(errors):
                        error_summary[error] = (
                            error_summary.get(error, 0) + 1
                        )

                    row["quality_errors"] = "|".join(sorted(set(errors)))
                    rejected_writer.writerow(row)

                else:
                    valid_count += 1
                    valid_writer.writerow(row)

    result = {
        "dataset": dataset,
        "total_records": total,
        "valid_records": valid_count,
        "rejected_records": rejected_count,
        "duplicate_primary_keys": duplicate_count,
        "error_summary": error_summary
    }

    print(
        f"{dataset.upper():12} | "
        f"Total: {total:,} | "
        f"Valid: {valid_count:,} | "
        f"Rejected: {rejected_count:,}"
    )

    return result


def run_quality_engine():

    print("=" * 70)
    print("RETAILPULSE DATA QUALITY ENGINE")
    print("=" * 70)

    started_at = datetime.now(timezone.utc)

    # Load reference keys
    reference_keys = {
        "customers": load_keys("customers.csv", "customer_id"),
        "products": load_keys("products.csv", "product_id"),
        "orders": load_keys("orders.csv", "order_id"),
        "order_items": load_keys("order_items.csv", "order_item_id")
    }

    # Process all datasets
    datasets = [
        "customers",
        "products",
        "orders",
        "order_items",
        "payments",
        "returns"
    ]

    results = []

    for dataset in datasets:
        result = process_dataset(dataset, reference_keys)
        results.append(result)

    finished_at = datetime.now(timezone.utc)

    total_records = sum(r["total_records"] for r in results)
    total_valid = sum(r["valid_records"] for r in results)
    total_rejected = sum(r["rejected_records"] for r in results)

    report = {
        "batch_name": BATCH_NAME,
        "pipeline": "RetailPulse Data Quality Engine",
        "started_at": started_at.isoformat(),
        "finished_at": finished_at.isoformat(),
        "duration_seconds": round(
            (finished_at - started_at).total_seconds(), 2
        ),
        "total_records": total_records,
        "valid_records": total_valid,
        "rejected_records": total_rejected,
        "quality_percentage": round(
            (total_valid / total_records) * 100, 6
        ) if total_records else 0,
        "datasets": results
    }

    report_file = REPORT_DIR / f"{BATCH_NAME}_quality_report.json"

    with open(report_file, "w", encoding="utf-8") as f:
        json.dump(report, f, indent=4)

    print("\n" + "=" * 70)
    print("QUALITY SUMMARY")
    print("=" * 70)

    print(f"Total records   : {total_records:,}")
    print(f"Valid records   : {total_valid:,}")
    print(f"Rejected records: {total_rejected:,}")
    print(f"Quality score  : {report['quality_percentage']:.6f}%")
    print(f"Duration       : {report['duration_seconds']} seconds")
    print(f"Report         : {report_file}")

    print("\nData quality processing completed.")

    return report


if __name__ == "__main__":
    report = run_quality_engine()

    if report["rejected_records"] > 0:
        print("\nQUALITY GATE: FAIL")
        sys.exit(1)

    print("\nQUALITY GATE: PASS")
    sys.exit(0)
