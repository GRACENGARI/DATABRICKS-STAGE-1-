# Databricks notebook source
# MAGIC %md
# MAGIC # 01 · Bronze Layer — Raw Ingestion
# MAGIC Incrementally loads every file from the landing volume into raw bronze tables.
# MAGIC - CSV batches (txn_batch_1 … txn_batch_6) → `bronze.transactions_raw`
# MAGIC - JSON Lines batch (txn_batch_7) → same table, schema-merged
# MAGIC - Reference CSVs → individual bronze tables
# MAGIC
# MAGIC **Run this notebook inside your Lakeflow pipeline.**
# MAGIC Auto Loader tracks checkpoints so each file is loaded exactly once.

# COMMAND ----------
# MAGIC %md ## Config — change CATALOG if needed

# COMMAND ----------
CATALOG = "kobopay"
VOLUME  = f"/Volumes/{CATALOG}/raw/landing"

spark.sql(f"CREATE CATALOG IF NOT EXISTS {CATALOG}")
spark.sql(f"USE CATALOG {CATALOG}")
spark.sql("CREATE SCHEMA IF NOT EXISTS bronze")
spark.sql("CREATE SCHEMA IF NOT EXISTS silver")
spark.sql("CREATE SCHEMA IF NOT EXISTS gold")

print(f"Catalog  : {CATALOG}")
print(f"Volume   : {VOLUME}")

# COMMAND ----------
# MAGIC %md ## 1 · Ingest reference files (full load — tiny, rarely changes)

# COMMAND ----------
from pyspark.sql import functions as F

def ingest_reference(name: str, path: str):
    """Load a reference CSV into a bronze table, overwriting each run (small files)."""
    df = (spark.read
          .option("header", True)
          .option("inferSchema", True)
          .csv(path))
    # Add ingestion metadata
    df = df.withColumn("_ingest_ts", F.current_timestamp()) \
           .withColumn("_source_file", F.lit(path))
    df.write.format("delta").mode("overwrite").saveAsTable(f"bronze.{name}")
    print(f"bronze.{name}: {df.count()} rows loaded")

ingest_reference("users",                  f"{VOLUME}/reference/users.csv")
ingest_reference("wallets",                f"{VOLUME}/reference/wallets.csv")
ingest_reference("banks",                  f"{VOLUME}/reference/banks.csv")
ingest_reference("failed_payment_reasons", f"{VOLUME}/reference/failed_payment_reasons.csv")

# COMMAND ----------
# MAGIC %md ## 2 · Ingest CSV transaction batches (Auto Loader — incremental)

# COMMAND ----------
csv_checkpoint = f"{VOLUME}/_checkpoints/bronze_txn_csv"

csv_stream = (
    spark.readStream
    .format("cloudFiles")
    .option("cloudFiles.format", "csv")
    .option("cloudFiles.schemaLocation", f"{VOLUME}/_schema/bronze_txn_csv")
    .option("cloudFiles.inferColumnTypes", True)
    .option("header", True)
    # Rescue malformed rows into a _rescued_data column instead of failing
    .option("cloudFiles.schemaEvolutionMode", "rescue")
    .option("rescuedDataColumn", "_rescued_data")
    .load(f"{VOLUME}/transactions/")
)

# Keep only files that look like CSVs (batch 7 is JSONL — handled separately)
csv_stream = (
    csv_stream
    .withColumn("_source_file", F.input_file_name())
    .withColumn("_ingest_ts",   F.current_timestamp())
    .withColumn("_file_format", F.lit("csv"))
    # Tag the batch number from filename for lineage
    .withColumn("_batch",
        F.regexp_extract(F.input_file_name(), r"txn_batch_(\d+)", 1).cast("int"))
    # Only process rows coming from .csv files
    .filter(F.input_file_name().rlike(r"\.csv$"))
)

(csv_stream.writeStream
    .format("delta")
    .option("checkpointLocation", csv_checkpoint)
    .option("mergeSchema", True)
    .outputMode("append")
    .trigger(availableNow=True)          # process all available files, then stop
    .toTable(f"{CATALOG}.bronze.transactions_raw")
    .awaitTermination())

print("CSV batches ingested.")

# COMMAND ----------
# MAGIC %md ## 3 · Ingest JSON Lines batch 7 (Auto Loader — incremental)
# MAGIC Batch 7 is JSON Lines (`.json`). We merge it into the same bronze table.

# COMMAND ----------
json_checkpoint = f"{VOLUME}/_checkpoints/bronze_txn_json"

json_stream = (
    spark.readStream
    .format("cloudFiles")
    .option("cloudFiles.format", "json")
    .option("cloudFiles.schemaLocation", f"{VOLUME}/_schema/bronze_txn_json")
    .option("cloudFiles.inferColumnTypes", True)
    .option("cloudFiles.schemaEvolutionMode", "rescue")
    .option("rescuedDataColumn", "_rescued_data")
    .load(f"{VOLUME}/transactions/")
)

json_stream = (
    json_stream
    .withColumn("_source_file", F.input_file_name())
    .withColumn("_ingest_ts",   F.current_timestamp())
    .withColumn("_file_format", F.lit("json"))
    .withColumn("_batch",
        F.regexp_extract(F.input_file_name(), r"txn_batch_(\d+)", 1).cast("int"))
    .filter(F.input_file_name().rlike(r"\.json$"))
)

(json_stream.writeStream
    .format("delta")
    .option("checkpointLocation", json_checkpoint)
    .option("mergeSchema", True)
    .outputMode("append")
    .trigger(availableNow=True)
    .toTable(f"{CATALOG}.bronze.transactions_raw")
    .awaitTermination())

print("JSON Lines batch ingested.")

# COMMAND ----------
# MAGIC %md ## 4 · Quick sanity check

# COMMAND ----------
total = spark.table(f"{CATALOG}.bronze.transactions_raw").count()
by_format = spark.table(f"{CATALOG}.bronze.transactions_raw") \
    .groupBy("_file_format", "_batch").count().orderBy("_batch")
print(f"Total rows in bronze.transactions_raw: {total:,}")
display(by_format)
