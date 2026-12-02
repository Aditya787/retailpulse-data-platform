from pyspark.sql import SparkSession
from pyspark.sql.functions import sum, count

import sys

BATCH_ID = sys.argv[1] if len(sys.argv) > 1 else "batch_001"

BASE_PATH = f"data/gold/{BATCH_ID}"

spark = SparkSession.builder \
    .appName("RetailPulse-Gold-Reconciliation") \
    .master("local[*]") \
    .getOrCreate()

# --------------------------------------------------
# READ GOLD DATASETS
# --------------------------------------------------

fact_sales = spark.read.parquet(f"{BASE_PATH}/fact_sales")
sales_summary = spark.read.parquet(f"{BASE_PATH}/sales_summary")
monthly_sales = spark.read.parquet(f"{BASE_PATH}/monthly_sales_analytics")
product_performance = spark.read.parquet(f"{BASE_PATH}/product_performance")

# --------------------------------------------------
# CALCULATE FACT SALES BASELINE
# --------------------------------------------------

fact_metrics = fact_sales.agg(
    count("*").alias("total_order_items"),
    sum("quantity").alias("total_units_sold"),
    sum("gross_amount").alias("total_gross_sales"),
    sum("discount_amount").alias("total_discount"),
    sum("sales_amount").alias("total_net_sales"),
    sum("total_refund_amount").alias("total_refunds")
).first()

# --------------------------------------------------
# EXTRACT SALES SUMMARY
# --------------------------------------------------

summary_metrics = sales_summary.first()

# --------------------------------------------------
# CALCULATE MONTHLY AGGREGATES
# --------------------------------------------------

monthly_metrics = monthly_sales.agg(
    sum("total_order_items").alias("total_order_items"),
    sum("total_units_sold").alias("total_units_sold"),
    sum("gross_sales").alias("total_gross_sales"),
    sum("total_discount").alias("total_discount"),
    sum("net_sales").alias("total_net_sales"),
    sum("total_refunds").alias("total_refunds")
).first()

# --------------------------------------------------
# CALCULATE PRODUCT AGGREGATES
# --------------------------------------------------

product_metrics = product_performance.agg(
    sum("total_order_items").alias("total_order_items"),
    sum("total_units_sold").alias("total_units_sold"),
    sum("gross_sales").alias("total_gross_sales"),
    sum("total_discount").alias("total_discount"),
    sum("net_sales").alias("total_net_sales"),
    sum("total_refunds").alias("total_refunds")
).first()

# --------------------------------------------------
# RECONCILIATION FUNCTION
# --------------------------------------------------

validation_results = []

def validate_metric(metric_name, source_value, target_value, tolerance=0.01):

    difference = abs(float(source_value or 0) - float(target_value or 0))

    status = "PASS" if difference <= tolerance else "FAIL"

    validation_results.append(status)

    print(
        f"{metric_name:<35} "
        f"{status:<8} "
        f"Difference: {difference}"
    )

# --------------------------------------------------
# RUN RECONCILIATION
# --------------------------------------------------

print("\n" + "=" * 75)
print("RETAILPULSE GOLD RECONCILIATION")
print("=" * 75)

print(f"Batch ID: {BATCH_ID}\n")

print("-" * 75)
print("FACT SALES vs SALES SUMMARY")
print("-" * 75)

validate_metric(
    "Total Order Items",
    fact_metrics["total_order_items"],
    summary_metrics["total_order_items"]
)

validate_metric(
    "Total Units Sold",
    fact_metrics["total_units_sold"],
    summary_metrics["total_units_sold"]
)

validate_metric(
    "Gross Sales",
    fact_metrics["total_gross_sales"],
    summary_metrics["total_gross_sales"]
)

validate_metric(
    "Total Discount",
    fact_metrics["total_discount"],
    summary_metrics["total_discount"]
)

validate_metric(
    "Net Sales",
    fact_metrics["total_net_sales"],
    summary_metrics["total_net_sales"]
)

validate_metric(
    "Total Refunds",
    fact_metrics["total_refunds"],
    summary_metrics["total_refunds"]
)

# --------------------------------------------------
# FACT SALES vs MONTHLY ANALYTICS
# --------------------------------------------------

print("\n" + "-" * 75)
print("FACT SALES vs MONTHLY ANALYTICS")
print("-" * 75)

validate_metric(
    "Monthly Total Order Items",
    fact_metrics["total_order_items"],
    monthly_metrics["total_order_items"]
)

validate_metric(
    "Monthly Total Units",
    fact_metrics["total_units_sold"],
    monthly_metrics["total_units_sold"]
)

validate_metric(
    "Monthly Gross Sales",
    fact_metrics["total_gross_sales"],
    monthly_metrics["total_gross_sales"]
)

validate_metric(
    "Monthly Discounts",
    fact_metrics["total_discount"],
    monthly_metrics["total_discount"]
)

validate_metric(
    "Monthly Net Sales",
    fact_metrics["total_net_sales"],
    monthly_metrics["total_net_sales"]
)

validate_metric(
    "Monthly Refunds",
    fact_metrics["total_refunds"],
    monthly_metrics["total_refunds"]
)

# --------------------------------------------------
# FACT SALES vs PRODUCT ANALYTICS
# --------------------------------------------------

print("\n" + "-" * 75)
print("FACT SALES vs PRODUCT ANALYTICS")
print("-" * 75)

validate_metric(
    "Product Total Order Items",
    fact_metrics["total_order_items"],
    product_metrics["total_order_items"]
)

validate_metric(
    "Product Total Units",
    fact_metrics["total_units_sold"],
    product_metrics["total_units_sold"]
)

validate_metric(
    "Product Gross Sales",
    fact_metrics["total_gross_sales"],
    product_metrics["total_gross_sales"]
)

validate_metric(
    "Product Discounts",
    fact_metrics["total_discount"],
    product_metrics["total_discount"]
)

validate_metric(
    "Product Net Sales",
    fact_metrics["total_net_sales"],
    product_metrics["total_net_sales"]
)

validate_metric(
    "Product Refunds",
    fact_metrics["total_refunds"],
    product_metrics["total_refunds"]
)

# --------------------------------------------------
# FINAL STATUS
# --------------------------------------------------

# --------------------------------------------------
# FINAL STATUS
# --------------------------------------------------

print("\n" + "=" * 75)

failed_checks = validation_results.count("FAIL")
passed_checks = validation_results.count("PASS")

if failed_checks == 0:
    print("OVERALL STATUS: PASS")
    print("All Gold datasets are successfully reconciled.")
else:
    print("OVERALL STATUS: FAIL")
    print("Gold reconciliation failed. Pipeline execution must stop.")

print(f"Passed checks: {passed_checks}")
print(f"Failed checks: {failed_checks}")
print(f"Total checks : {len(validation_results)}")

print("=" * 75)

spark.stop()

if failed_checks > 0:
    sys.exit(1)
else:
    sys.exit(0)