
import csv
import random
from pathlib import Path
from datetime import datetime, timedelta

import numpy as np
from faker import Faker

# --------------------------------------------------
# 1. CONFIGURATION
# --------------------------------------------------

fake = Faker("en_IN")

BASE_DIR = Path(__file__).resolve().parents[2]
SOURCE_DIR = BASE_DIR / "data" / "source"
SOURCE_DIR.mkdir(parents=True, exist_ok=True)

NUM_CUSTOMERS = 100_000
NUM_PRODUCTS = 10_000
NUM_ORDERS = 1_000_000
CHUNK_SIZE = 50_000

START_DATE = datetime(2024, 1, 1)
END_DATE = datetime(2026, 11, 30)

random.seed(42)
np.random.seed(42)

# --------------------------------------------------
# 2. HELPER FUNCTIONS
# --------------------------------------------------

def random_date(start, end):
    days = (end - start).days
    return start + timedelta(days=random.randint(0, days))


def write_header(filename, columns):
    with open(SOURCE_DIR / filename, "w", newline="") as f:
        writer = csv.writer(f)
        writer.writerow(columns)


def append_rows(filename, rows):
    if not rows:
        return

    with open(SOURCE_DIR / filename, "a", newline="") as f:
        writer = csv.writer(f)
        writer.writerows(rows)


def random_choice(values, probabilities=None):
    return np.random.choice(values, p=probabilities)


# --------------------------------------------------
# 3. GENERATE CUSTOMERS
# --------------------------------------------------

print("Generating customers...")

customer_ids = list(range(1, NUM_CUSTOMERS + 1))

write_header(
    "customers.csv",
    ["customer_id", "customer_name", "email",
     "city", "state", "signup_date"]
)

customer_batch = []

cities = [
    ("Bhubaneswar", "Odisha"),
    ("Cuttack", "Odisha"),
    ("Mumbai", "Maharashtra"),
    ("Delhi", "Delhi"),
    ("Bengaluru", "Karnataka"),
    ("Hyderabad", "Telangana"),
    ("Chennai", "Tamil Nadu"),
    ("Kolkata", "West Bengal"),
    ("Pune", "Maharashtra"),
    ("Jaipur", "Rajasthan")
]

for customer_id in customer_ids:

    city, state = random.choice(cities)

    customer_batch.append([
        customer_id,
        fake.name(),
        fake.email(),
        city,
        state,
        random_date(START_DATE, END_DATE).date()
    ])

    if len(customer_batch) >= CHUNK_SIZE:
        append_rows("customers.csv", customer_batch)
        customer_batch.clear()

append_rows("customers.csv", customer_batch)

print(f"Customers generated: {NUM_CUSTOMERS:,}")


# --------------------------------------------------
# 4. GENERATE PRODUCTS
# --------------------------------------------------

print("Generating products...")

product_ids = list(range(1, NUM_PRODUCTS + 1))

categories = [
    "Electronics",
    "Clothing",
    "Home & Kitchen",
    "Beauty",
    "Sports",
    "Books",
    "Accessories"
]

write_header(
    "products.csv",
    ["product_id", "product_name", "category",
     "unit_price", "product_status"]
)

product_batch = []

for product_id in product_ids:

    category = random.choice(categories)

    product_batch.append([
        product_id,
        f"{category}_Product_{product_id}",
        category,
        round(random.uniform(100, 50000), 2),
        random_choice(["Active", "Inactive"], [0.95, 0.05])
    ])

    if len(product_batch) >= CHUNK_SIZE:
        append_rows("products.csv", product_batch)
        product_batch.clear()

append_rows("products.csv", product_batch)

print(f"Products generated: {NUM_PRODUCTS:,}")


# --------------------------------------------------
# 5. INITIALIZE TRANSACTION FILES
# --------------------------------------------------

print("Initializing transaction datasets...")

write_header(
    "orders.csv",
    ["order_id", "customer_id", "order_date",
     "order_status", "city", "state"]
)

write_header(
    "order_items.csv",
    ["order_item_id", "order_id", "product_id",
     "quantity", "unit_price", "discount"]
)

write_header(
    "payments.csv",
    ["payment_id", "order_id", "payment_date",
     "payment_method", "payment_amount", "payment_status"]
)

write_header(
    "returns.csv",
    ["return_id", "order_item_id", "return_date",
     "return_quantity", "refund_amount"]
)


# --------------------------------------------------
# 6. GENERATE ORDERS, ITEMS, PAYMENTS AND RETURNS
# --------------------------------------------------

print("Generating transactional data...")

order_item_id = 1
payment_id = 1
return_id = 1

order_batch = []
item_batch = []
payment_batch = []
return_batch = []

for order_id in range(1, NUM_ORDERS + 1):

    # Customer
    customer_id = random.choice(customer_ids)

    # Order date
    order_date = random_date(START_DATE, END_DATE)

    # Order status
    order_status = random_choice(
        ["Delivered", "Shipped", "Pending", "Cancelled"],
        [0.75, 0.10, 0.07, 0.08]
    )

    city, state = random.choice(cities)

    order_batch.append([
        order_id,
        customer_id,
        order_date.date(),
        order_status,
        city,
        state
    ])

    # --------------------------------------------------
    # ORDER ITEMS
    # --------------------------------------------------

    number_of_items = random.randint(1, 5)

    selected_products = random.sample(
        product_ids,
        number_of_items
    )

    order_total = 0

    current_order_item_ids = []

    for product_id in selected_products:

        quantity = random.randint(1, 5)

        unit_price = round(
            random.uniform(100, 50000), 2
        )

        discount = round(
            random.uniform(0, 0.20), 2
        )

        item_amount = round(
            quantity * unit_price * (1 - discount), 2
        )

        order_total += item_amount

        current_order_item_id = order_item_id

        current_order_item_ids.append(
            current_order_item_id
        )

        item_batch.append([
            order_item_id,
            order_id,
            product_id,
            quantity,
            unit_price,
            discount
        ])

        order_item_id += 1

        # --------------------------------------------------
        # RETURNS - only delivered orders
        # --------------------------------------------------

        if order_status == "Delivered" and random.random() < 0.03:

            return_quantity = random.randint(1, quantity)

            refund_amount = round(
                return_quantity * unit_price * (1 - discount), 2
            )

            return_date = order_date + timedelta(
                days=random.randint(1, 45)
            )

            return_batch.append([
                return_id,
                current_order_item_id,
                return_date.date(),
                return_quantity,
                refund_amount
            ])

            return_id += 1

    # --------------------------------------------------
    # PAYMENTS
    # --------------------------------------------------

    payment_method = random_choice(
        ["UPI", "Credit Card", "Debit Card", "Net Banking"],
        [0.40, 0.25, 0.20, 0.15]
    )

    payment_status = random_choice(
        ["Success", "Failed"],
        [0.90, 0.10]
    )

    payment_amount = round(order_total, 2)

    payment_date = order_date + timedelta(
        days=random.randint(0, 3)
    )

    payment_batch.append([
        payment_id,
        order_id,
        payment_date.date(),
        payment_method,
        payment_amount,
        payment_status
    ])

    payment_id += 1

    # --------------------------------------------------
    # WRITE BATCHES
    # --------------------------------------------------

    if order_id % CHUNK_SIZE == 0:

        append_rows("orders.csv", order_batch)
        append_rows("order_items.csv", item_batch)
        append_rows("payments.csv", payment_batch)
        append_rows("returns.csv", return_batch)

        order_batch.clear()
        item_batch.clear()
        payment_batch.clear()
        return_batch.clear()

        print(f"Orders generated: {order_id:,}")

# --------------------------------------------------
# 7. WRITE REMAINING DATA
# --------------------------------------------------

append_rows("orders.csv", order_batch)
append_rows("order_items.csv", item_batch)
append_rows("payments.csv", payment_batch)
append_rows("returns.csv", return_batch)

print("\n===================================")
print("DATA GENERATION COMPLETED")
print("===================================")
print(f"Customers : {NUM_CUSTOMERS:,}")
print(f"Products  : {NUM_PRODUCTS:,}")
print(f"Orders   : {NUM_ORDERS:,}")
print(f"Items    : {order_item_id - 1:,}")
print(f"Payments : {payment_id - 1:,}")
print(f"Returns : {return_id - 1:,}")
print(f"Location: {SOURCE_DIR}")
print("===================================")
