import sys
import atexit
from pyspark.sql import SparkSession
from pyspark.sql.functions import (
    col,
    coalesce,
    lit,
    sum as spark_sum,
    count,
    round
)

# ==================================================
# SPARK SESSION
# ==================================================

spark = (
    SparkSession.builder
    .appName("RetailPulse-Gold")
    .master("local[*]")
    .config("spark.sql.shuffle.partitions", "8")
    .getOrCreate()
)

spark.sparkContext.setLogLevel("WARN")
atexit.register(spark.stop)

# ==================================================
# PATHS
# ==================================================

BATCH_ID = sys.argv[1] if len(sys.argv) > 1 else "batch_001"

SILVER_PATH = f"data/silver/{BATCH_ID}"
GOLD_PATH = f"data/gold/{BATCH_ID}"

print(f"Processing batch: {BATCH_ID}")


# ==================================================
# READ SILVER TABLES
# ==================================================

orders = spark.read.parquet(f"{SILVER_PATH}/orders")
order_items = spark.read.parquet(f"{SILVER_PATH}/order_items")
products = spark.read.parquet(f"{SILVER_PATH}/products")
customers = spark.read.parquet(f"{SILVER_PATH}/customers")
returns = spark.read.parquet(f"{SILVER_PATH}/returns")


# ==================================================
# AGGREGATE RETURNS TO ORDER ITEM LEVEL
# ==================================================

returns_agg = (
    returns
    .groupBy("order_item_id")
    .agg(
        spark_sum("return_quantity").alias("total_return_quantity"),
        spark_sum("refund_amount").alias("total_refund_amount")
    )
)


# ==================================================
# BUILD GOLD FACT SALES
# GRAIN: ONE ROW PER ORDER ITEM
# ==================================================

gold_fact_sales = (
    order_items.alias("oi")

    .join(
        orders.alias("o"),
        col("oi.order_id") == col("o.order_id"),
        "inner"
    )

    .join(
        products.alias("p"),
        col("oi.product_id") == col("p.product_id"),
        "left"
    )

    .join(
        customers.alias("c"),
        col("o.customer_id") == col("c.customer_id"),
        "left"
    )

    .join(
        returns_agg.alias("r"),
        col("oi.order_item_id") == col("r.order_item_id"),
        "left"
    )

    .filter(col("o.order_status") == "DELIVERED")

    .select(
        col("oi.order_item_id"),
        col("oi.order_id"),
        col("o.customer_id"),
        col("p.product_id"),
        col("p.product_name"),
        col("p.category"),

        col("o.order_date"),
        col("o.order_status"),
        col("o.city").alias("order_city"),
        col("o.state").alias("order_state"),

        col("oi.quantity"),
        col("oi.unit_price"),
        col("oi.discount"),

        col("oi.gross_amount"),
        col("oi.discount_amount"),
        col("oi.net_amount").alias("sales_amount"),

        coalesce(
            col("r.total_return_quantity"),
            lit(0)
        ).alias("total_return_quantity"),

        coalesce(
            col("r.total_refund_amount"),
            lit(0.0)
        ).alias("total_refund_amount"),

        col("c.customer_name")
    )
)


# ==================================================
# GOLD SALES VALIDATION
# ==================================================

print("\n" + "=" * 60)
print("GOLD FACT SALES")
print("=" * 60)

gold_count = gold_fact_sales.count()

print(f"Gold Fact Sales Records: {gold_count:,}")

gold_fact_sales.show(10, truncate=False)

gold_fact_sales.printSchema()


# ==================================================
# WRITE GOLD FACT SALES
# ==================================================

gold_fact_sales.write \
    .mode("overwrite") \
    .parquet(f"{GOLD_PATH}/fact_sales")

print("\nFACT SALES WRITTEN SUCCESSFULLY")


# ==================================================
# SALES SUMMARY
# ==================================================

sales_summary = (
    gold_fact_sales
    .agg(
        count("*").alias("total_order_items"),
        spark_sum("quantity").alias("total_units_sold"),
        round(spark_sum("gross_amount"), 2).alias("total_gross_sales"),
        round(spark_sum("discount_amount"), 2).alias("total_discount"),
        round(spark_sum("sales_amount"), 2).alias("total_net_sales"),
        round(spark_sum("total_refund_amount"), 2).alias("total_refunds")
    )
)

sales_summary.show(truncate=False)


# ==================================================
# WRITE SALES SUMMARY
# ==================================================

sales_summary.write \
    .mode("overwrite") \
    .parquet(f"{GOLD_PATH}/sales_summary")

print("\nGOLD FACT SALES PIPELINE COMPLETED")

spark.stop()
