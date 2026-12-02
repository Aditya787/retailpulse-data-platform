import sys
import atexit
from pathlib import Path
from pyspark.sql import SparkSession
from pyspark.sql.functions import lit, current_timestamp
from pyspark.sql.types import (
    StructType,
    StructField,
    IntegerType,
    StringType,
    DoubleType,
    DateType
)

# --------------------------------------------------
# CONFIGURATION
# --------------------------------------------------

BASE_DIR = Path(__file__).resolve().parents[2]

BATCH_ID = sys.argv[1] if len(sys.argv) > 1 else "batch_001"

INPUT_DIR = BASE_DIR / "data" / "processed" / BATCH_ID
BRONZE_DIR = BASE_DIR / "data" / "bronze" / BATCH_ID

BRONZE_DIR.mkdir(parents=True, exist_ok=True)


# --------------------------------------------------
# SPARK SESSION
# --------------------------------------------------

spark = (
    SparkSession.builder
    .appName("RetailPulse-Bronze-Ingestion")
    .master("local[*]")
    .config("spark.sql.shuffle.partitions", "8")
    .getOrCreate()
)

spark.sparkContext.setLogLevel("WARN")
atexit.register(spark.stop)

# --------------------------------------------------
# SCHEMAS
# --------------------------------------------------

schemas = {

    "customers": StructType([
        StructField("customer_id", IntegerType(), False),
        StructField("customer_name", StringType(), True),
        StructField("email", StringType(), True),
        StructField("city", StringType(), True),
        StructField("state", StringType(), True),
        StructField("signup_date", DateType(), True)
    ]),

    "products": StructType([
        StructField("product_id", IntegerType(), False),
        StructField("product_name", StringType(), True),
        StructField("category", StringType(), True),
        StructField("unit_price", DoubleType(), True),
        StructField("product_status", StringType(), True)
    ]),

    "orders": StructType([
        StructField("order_id", IntegerType(), False),
        StructField("customer_id", IntegerType(), True),
        StructField("order_date", DateType(), True),
        StructField("order_status", StringType(), True),
        StructField("city", StringType(), True),
        StructField("state", StringType(), True)
    ]),

    "order_items": StructType([
        StructField("order_item_id", IntegerType(), False),
        StructField("order_id", IntegerType(), False),
        StructField("product_id", IntegerType(), False),
        StructField("quantity", IntegerType(), True),
        StructField("unit_price", DoubleType(), True),
        StructField("discount", DoubleType(), True)
    ]),

    "payments": StructType([
        StructField("payment_id", IntegerType(), False),
        StructField("order_id", IntegerType(), False),
        StructField("payment_date", DateType(), True),
        StructField("payment_method", StringType(), True),
        StructField("payment_amount", DoubleType(), True),
        StructField("payment_status", StringType(), True)
    ]),

    "returns": StructType([
        StructField("return_id", IntegerType(), False),
        StructField("order_item_id", IntegerType(), False),
        StructField("return_date", DateType(), True),
        StructField("return_quantity", IntegerType(), True),
        StructField("refund_amount", DoubleType(), True)
    ])
}


# --------------------------------------------------
# INGESTION
# --------------------------------------------------

datasets = list(schemas.keys())

print("=" * 70)
print("RETAILPULSE BRONZE INGESTION")
print("=" * 70)

total_records = 0

for dataset in datasets:

    print(f"\nProcessing {dataset}...")

    input_file = INPUT_DIR / f"{dataset}.csv"
    output_path = BRONZE_DIR / dataset

    # Read CSV using explicit schema
    df = (
        spark.read
        .format("csv")
        .option("header", "true")
        .option("dateFormat", "yyyy-MM-dd")
        .schema(schemas[dataset])
        .load(str(input_file))
    )

    # Add metadata columns
    bronze_df = (
        df.withColumn("batch_id", lit(BATCH_ID))
          .withColumn("ingestion_timestamp", current_timestamp())
          .withColumn("source_file", lit(f"{dataset}.csv"))
    )

    # Record count
    record_count = bronze_df.count()
    total_records += record_count

    # Write as Parquet
    bronze_df.write \
        .mode("overwrite") \
        .format("parquet") \
        .save(str(output_path))

    print(f"Dataset       : {dataset}")
    print(f"Records       : {record_count:,}")
    print(f"Output        : {output_path}")
    print("Status        : SUCCESS")


# --------------------------------------------------
# SUMMARY
# --------------------------------------------------

print("\n" + "=" * 70)
print("BRONZE INGESTION SUMMARY")
print("=" * 70)

print(f"Datasets processed : {len(datasets)}")
print(f"Total records     : {total_records:,}")
print(f"Bronze location   : {BRONZE_DIR}")
print("Status            : SUCCESS")

spark.stop()
