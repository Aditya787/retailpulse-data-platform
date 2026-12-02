
import csv
import sys
from pathlib import Path

BASE_DIR = Path(__file__).resolve().parents[2]

BATCH_ID = sys.argv[1] if len(sys.argv) > 1 else None

if BATCH_ID:
    SOURCE_DIR = BASE_DIR / "data" / "landing" / BATCH_ID
else:
    SOURCE_DIR = BASE_DIR / "data" / "source"


def load_keys(filename, key_column):
    """Load distinct keys from a CSV file."""

    keys = set()

    with open(SOURCE_DIR / filename, newline="", encoding="utf-8") as f:
        reader = csv.DictReader(f)

        for row in reader:
            value = row[key_column]

            if value:
                keys.add(value)

    print(f"Loaded {len(keys):,} keys from {filename}")
    return keys


def validate_foreign_keys(filename, fk_column, valid_keys):
    """Count foreign keys that don't exist in the parent dataset."""

    total_records = 0
    invalid_records = 0

    with open(SOURCE_DIR / filename, newline="", encoding="utf-8") as f:
        reader = csv.DictReader(f)

        for row in reader:
            total_records += 1
            foreign_key = row[fk_column]

            if not foreign_key or foreign_key not in valid_keys:
                invalid_records += 1

    return total_records, invalid_records


def main():

    print("=" * 65)
    print("RETAILPULSE REFERENTIAL INTEGRITY VALIDATION")
    print("=" * 65)

    results = {}

    # Load parent keys
    customer_ids = load_keys("customers.csv", "customer_id")
    product_ids = load_keys("products.csv", "product_id")
    order_ids = load_keys("orders.csv", "order_id")

    # --------------------------------------------------
    # ORDERS -> CUSTOMERS
    # --------------------------------------------------

    total, invalid = validate_foreign_keys(
        "orders.csv",
        "customer_id",
        customer_ids
    )

    results["Orders -> Customers"] = invalid

    print(
        f"\nOrders -> Customers: "
        f"{invalid:,} invalid out of {total:,}"
    )

    # --------------------------------------------------
    # ORDER ITEMS -> ORDERS
    # --------------------------------------------------

    total, invalid = validate_foreign_keys(
        "order_items.csv",
        "order_id",
        order_ids
    )

    results["Order Items -> Orders"] = invalid

    print(
        f"Order Items -> Orders: "
        f"{invalid:,} invalid out of {total:,}"
    )

    # --------------------------------------------------
    # ORDER ITEMS -> PRODUCTS
    # --------------------------------------------------

    total, invalid = validate_foreign_keys(
        "order_items.csv",
        "product_id",
        product_ids
    )

    results["Order Items -> Products"] = invalid

    print(
        f"Order Items -> Products: "
        f"{invalid:,} invalid out of {total:,}"
    )

    # --------------------------------------------------
    # PAYMENTS -> ORDERS
    # --------------------------------------------------

    total, invalid = validate_foreign_keys(
        "payments.csv",
        "order_id",
        order_ids
    )

    results["Payments -> Orders"] = invalid

    print(
        f"Payments -> Orders: "
        f"{invalid:,} invalid out of {total:,}"
    )

    # --------------------------------------------------
    # RETURNS -> ORDER ITEMS
    # --------------------------------------------------

    returned_item_ids = load_keys(
        "returns.csv",
        "order_item_id"
    )

    matched_return_item_ids = set()

    with open(
        SOURCE_DIR / "order_items.csv",
        newline="",
        encoding="utf-8"
    ) as f:

        reader = csv.DictReader(f)

        for row in reader:
            item_id = row["order_item_id"]

            if item_id in returned_item_ids:
                matched_return_item_ids.add(item_id)

    missing_return_item_ids = (
        returned_item_ids - matched_return_item_ids
    )

    invalid = len(missing_return_item_ids)

    results["Returns -> Order Items"] = invalid

    print(
        f"Returns -> Order Items: "
        f"{invalid:,} invalid "
        f"out of {len(returned_item_ids):,} distinct returned item IDs"
    )

    # --------------------------------------------------
    # FINAL SUMMARY
    # --------------------------------------------------

    print("\n" + "=" * 65)
    print("INTEGRITY VALIDATION SUMMARY")
    print("=" * 65)

    passed = 0
    failed = 0

    for relationship, invalid_count in results.items():

        if invalid_count == 0:
            passed += 1
            print(f"{relationship}: PASS")
        else:
            failed += 1
            print(f"{relationship}: FAIL | {invalid_count:,} invalid records")

    print("\n" + "=" * 65)
    print(f"Relationships passed : {passed}")
    print(f"Relationships failed : {failed}")

    if failed > 0:
        print("OVERALL STATUS : FAIL")
        print("Referential integrity validation failed.")
        return 1

    print("OVERALL STATUS : PASS")
    print("Referential integrity validation completed successfully.")

    return 0


if __name__ == "__main__":
    raise SystemExit(main())
