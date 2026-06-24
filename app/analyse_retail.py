from pyspark.sql import SparkSession
from pyspark.sql.functions import (
    col,
    sum as spark_sum,
    count,
    countDistinct,
    avg,
    max as spark_max,
    round as spark_round,
    desc,
    to_timestamp,
    date_format,
    datediff,
    lit,
    when,
    abs as spark_abs
)


# ============================================================
# 1. Initialisation Spark
# ============================================================

spark = (
    SparkSession.builder
    .appName("Analyse Big Data - Online Retail")
    .getOrCreate()
)

spark.sparkContext.setLogLevel("WARN")


# ============================================================
# 2. Chargement des données depuis HDFS
# ============================================================

input_path = "hdfs://namenode:9000/data/retail/online_retail.csv"

print("\n=== Chargement des données depuis HDFS ===")

df_raw = (
    spark.read
    .option("header", True)
    .option("inferSchema", True)
    .option("quote", "\"")
    .option("escape", "\"")
    .csv(input_path)
)

print("\nSchéma initial :")
df_raw.printSchema()

print("\nAperçu des données :")
df_raw.show(5, truncate=False)

print(f"\nNombre de lignes brutes : {df_raw.count()}")


# ============================================================
# 3. Nettoyage et transformation
# ============================================================

print("\n=== Nettoyage et transformation ===")

df = (
    df_raw
    .withColumn("InvoiceDateTS", to_timestamp(col("InvoiceDate"), "yyyy-MM-dd HH:mm:ss"))
    .withColumn("Quantity", col("Quantity").cast("int"))
    .withColumn("UnitPrice", col("UnitPrice").cast("double"))
    .withColumn("CustomerID", col("CustomerID").cast("int"))
    .withColumn("TotalPrice", spark_round(col("Quantity") * col("UnitPrice"), 2))
)

# Transactions annulées ou retours
df_returns = df.filter(
    (col("InvoiceNo").startswith("C")) |
    (col("Quantity") < 0)
)

# Transactions valides pour l'analyse commerciale
df_clean = df.filter(
    (col("InvoiceNo").isNotNull()) &
    (col("StockCode").isNotNull()) &
    (col("Description").isNotNull()) &
    (col("InvoiceDateTS").isNotNull()) &
    (col("Quantity") > 0) &
    (col("UnitPrice") > 0) &
    (~col("InvoiceNo").startswith("C"))
)

print(f"Nombre de lignes après nettoyage : {df_clean.count()}")
print(f"Nombre de lignes annulées / retours : {df_returns.count()}")

print("\nAperçu après nettoyage :")
df_clean.show(5, truncate=False)


# ============================================================
# 4. Indicateurs clés
# ============================================================

print("\n=== Indicateurs clés ===")

invoice_totals = (
    df_clean
    .groupBy("InvoiceNo")
    .agg(spark_round(spark_sum("TotalPrice"), 2).alias("InvoiceAmount"))
)

total_revenue = df_clean.agg(spark_round(spark_sum("TotalPrice"), 2)).first()[0]
total_orders = df_clean.select(countDistinct("InvoiceNo")).first()[0]
total_customers = df_clean.select(countDistinct("CustomerID")).first()[0]
total_products = df_clean.select(countDistinct("StockCode")).first()[0]
avg_basket = invoice_totals.agg(spark_round(avg("InvoiceAmount"), 2)).first()[0]

kpi_rows = [
    ("Chiffre d'affaires total", str(total_revenue)),
    ("Nombre de commandes", str(total_orders)),
    ("Nombre de clients uniques", str(total_customers)),
    ("Nombre de produits uniques", str(total_products)),
    ("Panier moyen", str(avg_basket))
]

kpi_df = spark.createDataFrame(kpi_rows, ["Indicateur", "Valeur"])

kpi_df.show(truncate=False)


# ============================================================
# 5. Top produits en quantité vendue
# ============================================================

print("\n=== Top 10 produits les plus vendus en quantité ===")

top_products_quantity = (
    df_clean
    .groupBy("StockCode", "Description")
    .agg(spark_sum("Quantity").alias("QuantiteVendue"))
    .orderBy(desc("QuantiteVendue"))
)

top_products_quantity.show(10, truncate=False)


# ============================================================
# 6. Top produits par chiffre d'affaires
# ============================================================

print("\n=== Top 10 produits par chiffre d'affaires ===")

top_products_revenue = (
    df_clean
    .groupBy("StockCode", "Description")
    .agg(spark_round(spark_sum("TotalPrice"), 2).alias("ChiffreAffaires"))
    .orderBy(desc("ChiffreAffaires"))
)

top_products_revenue.show(10, truncate=False)


# ============================================================
# 7. Analyse des ventes par pays
# ============================================================

print("\n=== Chiffre d'affaires par pays ===")

sales_by_country = (
    df_clean
    .groupBy("Country")
    .agg(
        spark_round(spark_sum("TotalPrice"), 2).alias("ChiffreAffaires"),
        countDistinct("InvoiceNo").alias("NombreCommandes"),
        countDistinct("CustomerID").alias("NombreClients")
    )
    .orderBy(desc("ChiffreAffaires"))
)

sales_by_country.show(20, truncate=False)


# ============================================================
# 8. Analyse temporelle mensuelle
# ============================================================

print("\n=== Evolution mensuelle du chiffre d'affaires ===")

monthly_sales = (
    df_clean
    .withColumn("Mois", date_format(col("InvoiceDateTS"), "yyyy-MM"))
    .groupBy("Mois")
    .agg(
        spark_round(spark_sum("TotalPrice"), 2).alias("ChiffreAffaires"),
        countDistinct("InvoiceNo").alias("NombreCommandes")
    )
    .orderBy("Mois")
)

monthly_sales.show(20, truncate=False)


# ============================================================
# 9. Analyse des retours / annulations
# ============================================================

print("\n=== Analyse des retours et annulations ===")

returns_analysis = (
    df_returns
    .agg(
        count("*").alias("NombreLignesRetour"),
        countDistinct("InvoiceNo").alias("NombreFacturesRetour"),
        spark_round(spark_sum(spark_abs(col("Quantity") * col("UnitPrice"))), 2).alias("MontantRetourEstime")
    )
)

returns_analysis.show(truncate=False)


# ============================================================
# 10. Segmentation client RFM
# R = Recence : nombre de jours depuis le dernier achat
# F = Frequence : nombre de commandes
# M = Montant : CA généré par le client
# ============================================================

print("\n=== Segmentation client RFM ===")

max_invoice_date = df_clean.agg(spark_max("InvoiceDateTS")).first()[0]

rfm = (
    df_clean
    .filter(col("CustomerID").isNotNull())
    .groupBy("CustomerID")
    .agg(
        datediff(lit(max_invoice_date), spark_max("InvoiceDateTS")).alias("RecenceJours"),
        countDistinct("InvoiceNo").alias("Frequence"),
        spark_round(spark_sum("TotalPrice"), 2).alias("Montant")
    )
)

rfm_segmented = (
    rfm
    .withColumn(
        "SegmentClient",
        when((col("RecenceJours") <= 30) & (col("Frequence") >= 5) & (col("Montant") >= 1000), "Meilleurs clients")
        .when((col("RecenceJours") <= 60) & (col("Frequence") >= 3), "Clients fideles")
        .when((col("RecenceJours") > 180), "Clients a reactiver")
        .otherwise("Clients standards")
    )
    .orderBy(desc("Montant"))
)

rfm_segmented.show(20, truncate=False)

segment_summary = (
    rfm_segmented
    .groupBy("SegmentClient")
    .agg(
        count("*").alias("NombreClients"),
        spark_round(avg("Montant"), 2).alias("MontantMoyen"),
        spark_round(avg("Frequence"), 2).alias("FrequenceMoyenne"),
        spark_round(avg("RecenceJours"), 2).alias("RecenceMoyenne")
    )
    .orderBy(desc("NombreClients"))
)

print("\n=== Synthèse des segments clients ===")
segment_summary.show(truncate=False)


# ============================================================
# 11. Export des résultats en CSV
# ============================================================

print("\n=== Export des résultats ===")

output_base = "/data/outputs"


def save_csv(dataframe, name):
    output_path = f"{output_base}/{name}"
    (
        dataframe
        .coalesce(1)
        .write
        .mode("overwrite")
        .option("header", True)
        .option("sep", ";")
        .option("quoteAll", True)
        .option("escape", "\"")
        .csv(output_path)
    )
    print(f"Export terminé : {output_path}")


save_csv(kpi_df, "kpi")
save_csv(top_products_quantity, "top_products_quantity")
save_csv(top_products_revenue, "top_products_revenue")
save_csv(sales_by_country, "sales_by_country")
save_csv(monthly_sales, "monthly_sales")
save_csv(returns_analysis, "returns_analysis")
save_csv(rfm_segmented, "rfm_segmented")
save_csv(segment_summary, "segment_summary")


print("\n=== Analyse terminée avec succès ===")

spark.stop()