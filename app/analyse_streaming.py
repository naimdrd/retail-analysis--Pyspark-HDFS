from pathlib import Path
from datetime import datetime
import csv

from pyspark.sql import SparkSession
from pyspark.sql.functions import (
    col,
    sum as spark_sum,
    count,
    countDistinct,
    round as spark_round
)
from pyspark.sql.types import (
    StructType,
    StructField,
    StringType,
    IntegerType,
    DoubleType
)


# ============================================================
# Configuration
# ============================================================

STREAM_INPUT = "/data/stream/input"
CHECKPOINT_DIR = "/data/stream/checkpoint"
OUTPUT_DIR = Path("/data/stream/output")

METRICS_FILE = OUTPUT_DIR / "live_metrics.csv"
COUNTRY_FILE = OUTPUT_DIR / "live_country_sales.csv"
PRODUCT_FILE = OUTPUT_DIR / "live_top_products.csv"
SEEN_ORDERS_FILE = OUTPUT_DIR / "seen_orders.txt"
SEEN_CUSTOMERS_FILE = OUTPUT_DIR / "seen_customers.txt"


# ============================================================
# Fonctions utilitaires sans pandas
# ============================================================

def read_seen_values(path: Path) -> set:
    if not path.exists():
        return set()

    with open(path, "r", encoding="utf-8") as file:
        return set(line.strip() for line in file if line.strip())


def write_seen_values(path: Path, values: set):
    with open(path, "w", encoding="utf-8") as file:
        for value in sorted(values):
            file.write(f"{value}\n")


def read_grouped_csv(path: Path, key_col: str, value_col: str) -> dict:
    data = {}

    if not path.exists():
        return data

    with open(path, "r", encoding="utf-8", newline="") as file:
        reader = csv.DictReader(file, delimiter=";")
        for row in reader:
            key = row.get(key_col)
            value = row.get(value_col)

            if key is not None and value is not None:
                try:
                    data[key] = float(value)
                except ValueError:
                    data[key] = 0.0

    return data


def write_grouped_csv(path: Path, data: dict, key_col: str, value_col: str):
    sorted_items = sorted(data.items(), key=lambda x: x[1], reverse=True)

    with open(path, "w", encoding="utf-8", newline="") as file:
        writer = csv.writer(file, delimiter=";", quotechar='"', quoting=csv.QUOTE_MINIMAL)
        writer.writerow([key_col, value_col])

        for key, value in sorted_items:
            writer.writerow([key, round(value, 2)])


def update_grouped_csv(path: Path, rows: list, key_col: str, value_col: str):
    current_data = read_grouped_csv(path, key_col, value_col)

    for row in rows:
        key = row[key_col]
        value = row[value_col] or 0.0

        if key is None:
            continue

        current_data[str(key)] = current_data.get(str(key), 0.0) + float(value)

    write_grouped_csv(path, current_data, key_col, value_col)


def read_last_metrics(path: Path):
    if not path.exists():
        return {
            "CumulativeRevenue": 0.0,
            "CumulativeRows": 0
        }

    last_row = None

    with open(path, "r", encoding="utf-8", newline="") as file:
        reader = csv.DictReader(file, delimiter=";")
        for row in reader:
            last_row = row

    if last_row is None:
        return {
            "CumulativeRevenue": 0.0,
            "CumulativeRows": 0
        }

    return {
        "CumulativeRevenue": float(last_row.get("CumulativeRevenue", 0) or 0),
        "CumulativeRows": int(float(last_row.get("CumulativeRows", 0) or 0))
    }


def append_metrics(path: Path, row: dict):
    file_exists = path.exists()

    fieldnames = [
        "Timestamp",
        "BatchId",
        "BatchRevenue",
        "BatchRows",
        "CumulativeRevenue",
        "CumulativeRows",
        "CumulativeOrders",
        "CumulativeCustomers"
    ]

    with open(path, "a", encoding="utf-8", newline="") as file:
        writer = csv.DictWriter(file, fieldnames=fieldnames, delimiter=";")

        if not file_exists:
            writer.writeheader()

        writer.writerow(row)


# ============================================================
# Traitement d'un micro-batch Spark
# ============================================================

def process_batch(batch_df, batch_id: int):
    OUTPUT_DIR.mkdir(parents=True, exist_ok=True)

    if batch_df.rdd.isEmpty():
        return

    print(f"\n=== Traitement micro-batch {batch_id} ===")

    batch_df = batch_df.cache()

    metrics_row = batch_df.agg(
        spark_round(spark_sum("TotalPrice"), 2).alias("BatchRevenue"),
        count("*").alias("BatchRows"),
        countDistinct("InvoiceNo").alias("BatchOrders"),
        countDistinct("CustomerID").alias("BatchCustomers")
    ).collect()[0]

    batch_revenue = float(metrics_row["BatchRevenue"] or 0.0)
    batch_rows = int(metrics_row["BatchRows"] or 0)

    orders = batch_df.select("InvoiceNo").distinct().collect()
    customers = batch_df.select("CustomerID").where(col("CustomerID").isNotNull()).distinct().collect()

    seen_orders = read_seen_values(SEEN_ORDERS_FILE)
    seen_customers = read_seen_values(SEEN_CUSTOMERS_FILE)

    for row in orders:
        seen_orders.add(str(row["InvoiceNo"]))

    for row in customers:
        seen_customers.add(str(row["CustomerID"]))

    write_seen_values(SEEN_ORDERS_FILE, seen_orders)
    write_seen_values(SEEN_CUSTOMERS_FILE, seen_customers)

    previous_metrics = read_last_metrics(METRICS_FILE)

    cumulative_revenue = previous_metrics["CumulativeRevenue"] + batch_revenue
    cumulative_rows = previous_metrics["CumulativeRows"] + batch_rows

    append_metrics(
        METRICS_FILE,
        {
            "Timestamp": datetime.now().strftime("%Y-%m-%d %H:%M:%S"),
            "BatchId": batch_id,
            "BatchRevenue": round(batch_revenue, 2),
            "BatchRows": batch_rows,
            "CumulativeRevenue": round(cumulative_revenue, 2),
            "CumulativeRows": cumulative_rows,
            "CumulativeOrders": len(seen_orders),
            "CumulativeCustomers": len(seen_customers)
        }
    )

    country_rows = (
        batch_df
        .groupBy("Country")
        .agg(spark_round(spark_sum("TotalPrice"), 2).alias("Revenue"))
        .collect()
    )

    update_grouped_csv(
        COUNTRY_FILE,
        country_rows,
        "Country",
        "Revenue"
    )

    product_rows = (
        batch_df
        .groupBy("Description")
        .agg(spark_round(spark_sum("TotalPrice"), 2).alias("Revenue"))
        .collect()
    )

    update_grouped_csv(
        PRODUCT_FILE,
        product_rows,
        "Description",
        "Revenue"
    )

    print(
        f"Batch {batch_id} traité : "
        f"CA batch = {batch_revenue:.2f}, "
        f"lignes = {batch_rows}, "
        f"commandes cumulées = {len(seen_orders)}"
    )

    batch_df.unpersist()


# ============================================================
# Application Spark Structured Streaming
# ============================================================

spark = (
    SparkSession.builder
    .appName("Analyse Streaming - Online Retail")
    .getOrCreate()
)

spark.sparkContext.setLogLevel("WARN")

schema = StructType([
    StructField("InvoiceNo", StringType(), True),
    StructField("StockCode", StringType(), True),
    StructField("Description", StringType(), True),
    StructField("Quantity", IntegerType(), True),
    StructField("InvoiceDate", StringType(), True),
    StructField("UnitPrice", DoubleType(), True),
    StructField("CustomerID", StringType(), True),
    StructField("Country", StringType(), True)
])

stream_df = (
    spark.readStream
    .schema(schema)
    .option("header", True)
    .option("sep", ";")
    .option("quote", "\"")
    .option("escape", "\"")
    .csv(STREAM_INPUT)
)

clean_stream_df = (
    stream_df
    .filter(col("InvoiceNo").isNotNull())
    .filter(col("Quantity") > 0)
    .filter(col("UnitPrice") > 0)
    .filter(~col("InvoiceNo").startswith("C"))
    .withColumn("TotalPrice", spark_round(col("Quantity") * col("UnitPrice"), 2))
)

query = (
    clean_stream_df
    .writeStream
    .foreachBatch(process_batch)
    .option("checkpointLocation", CHECKPOINT_DIR)
    .trigger(processingTime="5 seconds")
    .start()
)

print("=== Streaming démarré ===")
print(f"Lecture du dossier : {STREAM_INPUT}")
print(f"Résultats live : {OUTPUT_DIR}")

query.awaitTermination()