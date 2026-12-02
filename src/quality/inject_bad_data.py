
import csv
import shutil
from pathlib import Path

# --------------------------------------------------
# CONFIGURATION
# --------------------------------------------------

BASE_DIR = Path(__file__).resolve().parents[2]

SOURCE_DIR = BASE_DIR / "data" / "source"
LANDING_DIR = BASE_DIR / "data" / "landing" / "batch_001"

LANDING_DIR.mkdir(parents=True, exist_ok=True)


# --------------------------------------------------
# COPY SOURCE FILES INTO LANDING
# --------------------------------------------------

def copy_source_files():

    files = [
        "customers.csv",
        "products.csv",
        "orders.csv",
        "order_items.csv",
        "payments.csv",
        "returns.csv"
    ]

    for filename in files:

        shutil.copy2(
            SOURCE_DIR / filename,
            LANDING_DIR / filename
        )

    print("Source files copied to batch_001")


# --------------------------------------------------
# GENERIC CSV REWRITE FUNCTION
# --------------------------------------------------

def rewrite_csv(filename, corruption_function):

    file_path = LANDING_DIR / filename
    temp_path = LANDING_DIR / f"temp_{filename}"

    with open(file_path, "r", newline="", encoding="utf-8") as source:
        reader = csv.DictReader(source)

        columns = reader.fieldnames

        with open(temp_path, "w", newline="", encoding="utf-8") as target:

            writer = csv.DictWriter(target, fieldnames=columns)
            writer.writeheader()

            for row_number, row in enumerate(reader, start=1):

                corruption_function(row, row_number, writer)

                writer.writerow(row)

    temp_path.replace(file_path)


# --------------------------------------------------
# CORRUPT PRODUCTS
# --------------------------------------------------

def corrupt_products(row, row_number, writer):

    if row_number == 20:
        row["category"] = ""

    if row_number == 30:
        row["unit_price"] = "-500"


# --------------------------------------------------
# CORRUPT ORDERS
# --------------------------------------------------

def corrupt_orders(row, row_number, writer):

    if row_number == 50:
        row["customer_id"] = "99999999"

    if row_number == 60:
        row["customer_id"] = ""

    # Inject duplicate order
    if row_number == 1000:
        writer.writerow(row)


# --------------------------------------------------
# CORRUPT ORDER ITEMS
# --------------------------------------------------

def corrupt_order_items(row, row_number, writer):

    if row_number == 100:
        row["quantity"] = "-5"

    if row_number == 200:
        row["unit_price"] = "-1000"

    if row_number == 300:
        row["product_id"] = "99999999"

    if row_number == 400:
        row["discount"] = "1.50"


# --------------------------------------------------
# CORRUPT PAYMENTS
# --------------------------------------------------

def corrupt_payments(row, row_number, writer):

    if row_number == 50:
        row["payment_status"] = "UNKNOWN"


# --------------------------------------------------
# EXECUTION
# --------------------------------------------------

def main():

    print("=" * 60)
    print("RETAILPULSE DATA CORRUPTION SIMULATOR")
    print("=" * 60)

    copy_source_files()

    print("Injecting defects...")

    rewrite_csv("products.csv", corrupt_products)
    rewrite_csv("orders.csv", corrupt_orders)
    rewrite_csv("order_items.csv", corrupt_order_items)
    rewrite_csv("payments.csv", corrupt_payments)

    print("\nDefects injected successfully.")
    print(f"Landing zone: {LANDING_DIR}")

    print("\nOriginal source files remain unchanged.")
    print("Corrupted files are isolated in batch_001.")


if __name__ == "__main__":
    main()
