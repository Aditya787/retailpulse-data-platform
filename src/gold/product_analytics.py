
import sys
import atexit
from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.window import Window


# --------------------------------------------------
# 1. Initialize Spark
# --------------------------------------------------

spark = (
    SparkSession.builder
    .appName("RetailPulse_Product_Analytics")
    .master("local[*]")
    .config("spark.sql.shuffle.partitions", "8")
    .getOrCreate()
)

# Register Spark cleanup
atexit.register(spark.stop)


# --------------------------------------------------
# 2. Read Gold Fact Sales
# --------------------------------------------------

BATCH_ID = sys.argv[1] if len(sys.argv) > 1 else "batch_001"

fact_sales_path = f"data/gold/{BATCH_ID}/fact_sales"

print(f"Processing batch: {BATCH_ID}")
print(f"Reading Gold Fact Sales: {fact_sales_path}")

sales = spark.read.parquet(fact_sales_path)


# --------------------------------------------------
# 3. Aggregate data at product level
# --------------------------------------------------

product_performance = (
    sales
    .groupBy("product_id", "product_name", "category")
    .agg(
        F.countDistinct("order_id").alias("total_orders"),
        F.countDistinct("customer_id").alias("total_customers"),
        F.count("order_item_id").alias("total_order_items"),
        F.sum("quantity").alias("total_units_sold"),
        F.sum("gross_amount").alias("gross_sales"),
        F.sum("discount_amount").alias("total_discount"),
        F.sum("sales_amount").alias("net_sales"),
        F.sum("total_refund_amount").alias("total_refunds"),
        F.sum("total_return_quantity").alias("total_returned_units")
    )
)


# --------------------------------------------------
# 4. Calculate return rate
# --------------------------------------------------

product_performance = (
    product_performance
    .withColumn(
        "return_rate_pct",
        F.when(
            F.col("total_units_sold") > 0,
            (F.col("total_returned_units") / F.col("total_units_sold")) * 100
        ).otherwise(0)
    )
)


# --------------------------------------------------
# 5. Define category ranking window
# --------------------------------------------------

category_window = Window.partitionBy("category").orderBy(
    F.col("net_sales").desc()
)


# --------------------------------------------------
# 6. Calculate product rankings
# --------------------------------------------------

product_performance = (
    product_performance
    .withColumn(
        "category_revenue_rank",
        F.rank().over(category_window)
    )
    .withColumn(
        "category_dense_rank",
        F.dense_rank().over(category_window)
    )
)


# --------------------------------------------------
# 7. Write Gold dataset
# --------------------------------------------------

output_path = f"data/gold/{BATCH_ID}/product_performance"

product_performance.write.mode("overwrite").parquet(output_path)


# --------------------------------------------------
# 8. Display top performing products
# --------------------------------------------------

print("\nTOP 20 PRODUCTS BY REVENUE\n")

product_performance.orderBy(
    F.col("net_sales").desc()
).show(20, truncate=False)


print("\nTOP PRODUCTS WITHIN EACH CATEGORY\n")

product_performance.filter(
    F.col("category_revenue_rank") <= 3
).orderBy(
    "category",
    "category_revenue_rank"
).show(100, truncate=False)


print("\nPRODUCT ANALYTICS COMPLETED SUCCESSFULLY!")
print(f"Output saved to: {output_path}")


spark.stop()
