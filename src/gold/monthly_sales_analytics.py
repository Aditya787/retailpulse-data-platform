
import sys
import atexit
from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.window import Window


# Initialize Spark
spark = (
    SparkSession.builder
    .appName("RetailPulse_Monthly_Sales_Analytics")
    .master("local[*]")
    .config("spark.sql.shuffle.partitions", "8")
    .getOrCreate()
)

# Register Spark cleanup
atexit.register(spark.stop)


# Read Gold Fact Sales
BATCH_ID = sys.argv[1] if len(sys.argv) > 1 else "batch_001"

fact_sales_path = f"data/gold/{BATCH_ID}/fact_sales"

print(f"Processing batch: {BATCH_ID}")
print(f"Reading Gold Fact Sales: {fact_sales_path}")

sales = spark.read.parquet(fact_sales_path)

# Aggregate sales at monthly level
monthly_sales = (
    sales
    .withColumn("month_start", F.trunc("order_date", "month"))
    .groupBy("month_start")
    .agg(
        F.countDistinct("order_id").alias("total_orders"),
        F.countDistinct("customer_id").alias("total_customers"),
        F.count("order_item_id").alias("total_order_items"),
        F.sum("quantity").alias("total_units_sold"),
        F.sum("gross_amount").alias("gross_sales"),
        F.sum("discount_amount").alias("total_discount"),
        F.sum("sales_amount").alias("net_sales"),
        F.sum("total_refund_amount").alias("total_refunds")
    )
)

# Define chronological window
monthly_window = Window.orderBy("month_start")

# Calculate previous month's sales
monthly_sales = (
    monthly_sales
    .withColumn(
        "previous_month_sales",
        F.lag("net_sales", 1).over(monthly_window)
    )
)

# Calculate month-over-month growth
monthly_sales = (
    monthly_sales
    .withColumn(
        "mom_growth_pct",
        F.when(
            F.col("previous_month_sales").isNotNull()
            & (F.col("previous_month_sales") != 0),
            (
                (F.col("net_sales") - F.col("previous_month_sales"))
                / F.col("previous_month_sales")
            ) * 100
        )
    )
    .orderBy("month_start")
)

# Write Gold analytics dataset
output_path = f"data/gold/{BATCH_ID}/monthly_sales_analytics"

monthly_sales.write.mode("overwrite").parquet(output_path)

# Display results
monthly_sales.show(50, truncate=False)

print("Monthly Sales Analytics completed successfully!")
print(f"Output saved to: {output_path}")

spark.stop()
