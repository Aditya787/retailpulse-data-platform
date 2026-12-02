import sys
import atexit
from pyspark.sql import SparkSession
from pyspark.sql.functions import (
    col,
    trim,
    lower,
    initcap,
    upper,
    when,
    round,
    current_timestamp
)

# --------------------------------------------------
# SPARK SESSION
# --------------------------------------------------

spark = (
    SparkSession.builder
    .appName("RetailPulse-Silver")
    .master("local[*]")
    .config("spark.sql.shuffle.partitions", "8")
    .getOrCreate()
)

spark.sparkContext.setLogLevel("WARN")
atexit.register(spark.stop)

# --------------------------------------------------
# PATHS
# --------------------------------------------------

BATCH_ID = sys.argv[1] if len(sys.argv) > 1 else "batch_001"

BRONZE_PATH = f"data/bronze/{BATCH_ID}"
SILVER_PATH = f"data/silver/{BATCH_ID}"

print(f"Processing batch: {BATCH_ID}")


# --------------------------------------------------
# READ BRONZE DATA
# --------------------------------------------------

customers = spark.read.parquet(f"{BRONZE_PATH}/customers")
products = spark.read.parquet(f"{BRONZE_PATH}/products")
orders = spark.read.parquet(f"{BRONZE_PATH}/orders")
order_items = spark.read.parquet(f"{BRONZE_PATH}/order_items")
payments = spark.read.parquet(f"{BRONZE_PATH}/payments")
returns = spark.read.parquet(f"{BRONZE_PATH}/returns")


# --------------------------------------------------
# CUSTOMERS TRANSFORMATION
# --------------------------------------------------

silver_customers = (
    customers
    .dropDuplicates(["customer_id"])
    .withColumn("customer_name", trim(col("customer_name")))
    .withColumn("email", lower(trim(col("email"))))
    .withColumn("city", initcap(trim(col("city"))))
    .withColumn("state", initcap(trim(col("state"))))
)


# --------------------------------------------------
# PRODUCTS TRANSFORMATION
# --------------------------------------------------

silver_products = (
    products
    .dropDuplicates(["product_id"])
    .withColumn("product_name", trim(col("product_name")))
    .withColumn("category", trim(col("category")))
    .withColumn("product_status", upper(trim(col("product_status"))))
    .filter(col("unit_price") > 0)
)


# --------------------------------------------------
# ORDERS TRANSFORMATION
# --------------------------------------------------

silver_orders = (
    orders
    .dropDuplicates(["order_id"])
    .withColumn("order_status", upper(trim(col("order_status"))))
    .withColumn("city", initcap(trim(col("city"))))
    .withColumn("state", initcap(trim(col("state"))))
)


# --------------------------------------------------
# ORDER ITEMS TRANSFORMATION
# --------------------------------------------------

silver_order_items = (
    order_items
    .dropDuplicates(["order_item_id"])
    .filter(
        (col("quantity") > 0) &
        (col("unit_price") > 0) &
        (col("discount") >= 0) &
        (col("discount") <= 1)
    )
    .withColumn(
        "gross_amount",
        round(col("quantity") * col("unit_price"), 2)
    )
    .withColumn(
        "discount_amount",
        round(col("quantity") * col("unit_price") * col("discount"), 2)
    )
    .withColumn(
        "net_amount",
        round(
            col("quantity") * col("unit_price") *
            (1 - col("discount")),
            2
        )
    )
)


# --------------------------------------------------
# PAYMENTS TRANSFORMATION
# --------------------------------------------------

silver_payments = (
    payments
    .dropDuplicates(["payment_id"])
    .withColumn("payment_method", upper(trim(col("payment_method"))))
    .withColumn("payment_status", upper(trim(col("payment_status"))))
    .filter(col("payment_amount") > 0)
)


# --------------------------------------------------
# RETURNS TRANSFORMATION
# --------------------------------------------------

silver_returns = (
    returns
    .dropDuplicates(["return_id"])
    .filter(
        (col("return_quantity") > 0) &
        (col("refund_amount") >= 0)
    )
    .withColumn(
        "refund_per_unit",
        when(
            col("return_quantity") > 0,
            round(col("refund_amount") / col("return_quantity"), 2)
        )
    )
)


# --------------------------------------------------
# WRITE SILVER DATA
# --------------------------------------------------

silver_tables = {
    "customers": silver_customers,
    "products": silver_products,
    "orders": silver_orders,
    "order_items": silver_order_items,
    "payments": silver_payments,
    "returns": silver_returns
}

print("\n" + "=" * 60)
print("RETAILPULSE SILVER PIPELINE")
print("=" * 60)

for table_name, df in silver_tables.items():

    output_path = f"{SILVER_PATH}/{table_name}"

    record_count = df.count()

    df.write \
        .mode("overwrite") \
        .parquet(output_path)

    print(f"{table_name.upper():15} | {record_count:,} records | SUCCESS")


print("\nSILVER PIPELINE COMPLETED SUCCESSFULLY")

spark.stop()
