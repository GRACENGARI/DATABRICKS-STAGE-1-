# Databricks notebook source
# MAGIC %md
# MAGIC # KoboPay Lakeflow Pipeline Definition
# MAGIC
# MAGIC This file defines the **entire** bronze → silver → gold pipeline as a single
# MAGIC Lakeflow (Spark Declarative Pipelines) pipeline.
# MAGIC
# MAGIC **How to deploy:**
# MAGIC 1. In Databricks: Jobs & Pipelines → Create → ETL pipeline
# MAGIC 2. Set Source: this notebook
# MAGIC 3. Set Catalog: `kobopay`, Target schema: `bronze` (pipeline manages bronze/silver/gold internally)
# MAGIC 4. Serverless: ON
# MAGIC 5. Add a trigger schedule (see `05_job_and_validation.py`)
# MAGIC
# MAGIC Free Edition allows **one active pipeline**. Everything lives here.

# COMMAND ----------
import dlt
from pyspark.sql import functions as F
from pyspark.sql.window import Window

CATALOG = "kobopay"
VOLUME  = f"/Volumes/{CATALOG}/raw/landing"

# ============================================================
# BRONZE: Reference tables (full reload — small files)
# ============================================================

@dlt.table(
    name="users_raw",
    comment="Raw users reference data from landing volume.",
    table_properties={"quality": "bronze"}
)
def users_raw():
    return (spark.read
            .option("header", True)
            .option("inferSchema", True)
            .csv(f"{VOLUME}/reference/users.csv")
            .withColumn("_ingest_ts", F.current_timestamp()))


@dlt.table(
    name="wallets_raw",
    comment="Raw wallets reference data.",
    table_properties={"quality": "bronze"}
)
def wallets_raw():
    return (spark.read
            .option("header", True)
            .option("inferSchema", True)
            .csv(f"{VOLUME}/reference/wallets.csv")
            .withColumn("_ingest_ts", F.current_timestamp()))


@dlt.table(
    name="banks_raw",
    comment="Raw banks reference data.",
    table_properties={"quality": "bronze"}
)
def banks_raw():
    return (spark.read
            .option("header", True)
            .option("inferSchema", True)
            .csv(f"{VOLUME}/reference/banks.csv")
            .withColumn("_ingest_ts", F.current_timestamp()))


@dlt.table(
    name="failed_payment_reasons_raw",
    comment="Failure reason codes reference.",
    table_properties={"quality": "bronze"}
)
def failed_payment_reasons_raw():
    return (spark.read
            .option("header", True)
            .option("inferSchema", True)
            .csv(f"{VOLUME}/reference/failed_payment_reasons.csv")
            .withColumn("_ingest_ts", F.current_timestamp()))


# ============================================================
# BRONZE: Transaction streaming tables (Auto Loader — incremental)
# ============================================================

@dlt.table(
    name="transactions_csv_raw",
    comment="Incrementally loaded CSV transaction batches (batch 1-6).",
    table_properties={"quality": "bronze"}
)
def transactions_csv_raw():
    return (spark.readStream
            .format("cloudFiles")
            .option("cloudFiles.format", "csv")
            .option("cloudFiles.schemaLocation", f"{VOLUME}/_schema/dlt_csv")
            .option("cloudFiles.inferColumnTypes", True)
            .option("cloudFiles.schemaEvolutionMode", "rescue")
            .option("rescuedDataColumn", "_rescued_data")
            .option("header", True)
            .load(f"{VOLUME}/transactions/")
            .filter(F.input_file_name().rlike(r"\.csv$"))
            .withColumn("_source_file", F.input_file_name())
            .withColumn("_ingest_ts",   F.current_timestamp())
            .withColumn("_file_format", F.lit("csv"))
            .withColumn("_batch",
                F.regexp_extract(F.input_file_name(), r"txn_batch_(\d+)", 1).cast("int")))


@dlt.table(
    name="transactions_json_raw",
    comment="Incrementally loaded JSON Lines transaction batch 7.",
    table_properties={"quality": "bronze"}
)
def transactions_json_raw():
    return (spark.readStream
            .format("cloudFiles")
            .option("cloudFiles.format", "json")
            .option("cloudFiles.schemaLocation", f"{VOLUME}/_schema/dlt_json")
            .option("cloudFiles.inferColumnTypes", True)
            .option("cloudFiles.schemaEvolutionMode", "rescue")
            .option("rescuedDataColumn", "_rescued_data")
            .load(f"{VOLUME}/transactions/")
            .filter(F.input_file_name().rlike(r"\.json$"))
            .withColumn("_source_file", F.input_file_name())
            .withColumn("_ingest_ts",   F.current_timestamp())
            .withColumn("_file_format", F.lit("json"))
            .withColumn("_batch",
                F.regexp_extract(F.input_file_name(), r"txn_batch_(\d+)", 1).cast("int")))


# ============================================================
# SILVER: Combined + cleaned transactions
# ============================================================

def _std_bank(col_name):
    bank_map = {
        "GTB": "Guaranty Trust Bank", "GT Bank": "Guaranty Trust Bank",
        "GTBank": "Guaranty Trust Bank", "Access": "Access Bank",
        "AccessBank": "Access Bank", "Zenith": "Zenith Bank",
        "ZenithBank": "Zenith Bank", "UBA": "United Bank for Africa",
        "United Bank": "United Bank for Africa", "First Bank": "First Bank of Nigeria",
        "FBN": "First Bank of Nigeria", "FirstBank": "First Bank of Nigeria",
        "Fidelity": "Fidelity Bank", "Sterling": "Sterling Bank",
        "Stanbic": "Stanbic IBTC Bank", "Wema": "Wema Bank",
        "Kuda": "Kuda Bank", "Opay": "OPay", "OPay Digital": "OPay",
        "Palmpay": "PalmPay", "Moniepoint": "Moniepoint MFB",
        "Union Bank": "Union Bank of Nigeria", "Ecobank": "Ecobank Nigeria",
        "Polaris": "Polaris Bank", "FCMB": "First City Monument Bank",
    }
    expr = F.col(col_name)
    for k, v in bank_map.items():
        expr = F.when(F.trim(F.upper(F.col(col_name))) == k.upper(), v).otherwise(expr)
    return expr


def _parse_ts(col_name):
    return F.coalesce(
        F.to_timestamp(F.col(col_name), "yyyy-MM-dd'T'HH:mm:ss"),
        F.to_timestamp(F.col(col_name), "yyyy-MM-dd HH:mm:ss"),
        F.to_timestamp(F.col(col_name), "dd/MM/yyyy HH:mm:ss"),
        F.to_timestamp(F.col(col_name), "dd/MM/yyyy HH:mm"),
        F.to_timestamp(F.col(col_name), "MM/dd/yyyy HH:mm:ss"),
    )


VALID_STATUSES = ["SUCCESS", "FAILED", "PENDING", "REVERSED"]


@dlt.table(
    name="transactions",
    comment="Cleaned, standardised, deduplicated transactions. Silver layer.",
    table_properties={"quality": "silver", "delta.autoOptimize.optimizeWrite": "true"}
)
@dlt.expect_or_drop("valid_amount",    "amount_ngn > 0")
@dlt.expect_or_drop("valid_txn_id",    "txn_id IS NOT NULL")
@dlt.expect_or_drop("valid_timestamp", "created_at IS NOT NULL")
@dlt.expect("valid_status",            "status IN ('SUCCESS','FAILED','PENDING','REVERSED')")
@dlt.expect("known_sender",            "sender_user_id IS NOT NULL")
def transactions():
    csv  = dlt.read_stream("transactions_csv_raw")
    json = dlt.read_stream("transactions_json_raw")
    combined = csv.unionByName(json, allowMissingColumns=True)

    combined = (combined
        .withColumn("created_at",
            _parse_ts("created_at"))
        .withColumn("amount_ngn",
            F.regexp_replace(F.col("amount_ngn").cast("string"), "[^0-9.]", "").cast("double"))
        .withColumn("fee_ngn",
            F.regexp_replace(F.col("fee_ngn").cast("string"), "[^0-9.]", "").cast("double"))
        .withColumn("bank_name",     _std_bank("bank_name"))
        .withColumn("status",        F.upper(F.trim(F.col("status"))))
        .withColumn("wallet_debited",
            F.when(F.upper(F.trim(F.col("wallet_debited"))).isin(["Y","YES","TRUE","1"]), F.lit("Y"))
             .otherwise(F.lit("N")))
        .withColumn("created_at_wat",
            F.from_utc_timestamp(F.col("created_at"), "Africa/Lagos"))
        .withColumn("hour_wat",   F.hour(F.col("created_at_wat")))
        .withColumn("txn_date",   F.to_date(F.col("created_at_wat")))
    )

    # Deduplicate: keep first occurrence per txn_id
    dedup_w = Window.partitionBy("txn_id").orderBy(F.col("created_at").asc_nulls_last())
    combined = (combined
        .withColumn("_rn", F.row_number().over(dedup_w))
        .filter(F.col("_rn") == 1)
        .drop("_rn"))

    # Enrich with reference data
    users   = dlt.read("users_raw").select(
        "user_id", F.col("state").alias("sender_state"),
        "kyc_tier", "account_status")
    wallets = dlt.read("wallets_raw").select(
        "wallet_id", "wallet_type", "daily_limit_ngn", "wallet_status")
    reasons = dlt.read("failed_payment_reasons_raw").select(
        "reason_code", "reason_description", "reason_category", "is_retryable")

    return (combined
        .join(users,   combined["sender_user_id"]  == users["user_id"],       "left")
        .join(wallets, combined["sender_wallet_id"] == wallets["wallet_id"],  "left")
        .join(reasons, combined["failure_reason_code"] == reasons["reason_code"], "left")
        .drop("user_id", "wallet_id", "reason_code"))


# ============================================================
# GOLD: Materialised views — board answers
# ============================================================

@dlt.table(
    name="failure_rate_by_bank",
    comment="Q1: Failed transaction rate per bank, overall and in December.",
    table_properties={"quality": "gold"}
)
def failure_rate_by_bank():
    t = dlt.read("transactions")
    return (t
        .filter(F.col("bank_name").isNotNull())
        .withColumn("is_failed",   (F.col("status") == "FAILED").cast("int"))
        .withColumn("is_december", (F.col("txn_date") >= "2026-12-01").cast("int"))
        .groupBy("bank_name")
        .agg(
            F.count("*").alias("total_txns"),
            F.sum("is_failed").alias("failed_txns"),
            F.round(F.sum("is_failed") / F.count("*") * 100, 2).alias("failure_rate_pct"),
            F.sum(F.when(F.col("is_december")==1, 1).otherwise(0)).alias("dec_total"),
            F.sum(F.when((F.col("is_december")==1) & (F.col("is_failed")==1), 1).otherwise(0)).alias("dec_failed"),
        )
        .withColumn("dec_failure_rate_pct",
            F.round(F.col("dec_failed") / F.nullif(F.col("dec_total"), 0) * 100, 2))
        .orderBy(F.col("failure_rate_pct").desc()))


@dlt.table(
    name="transfer_corridors",
    comment="Q2: Top sender_state → dest_state transfer corridors.",
    table_properties={"quality": "gold"}
)
def transfer_corridors():
    t = dlt.read("transactions")
    return (t
        .filter(
            (F.col("txn_type") == "TRANSFER") &
            (F.col("status")   == "SUCCESS") &
            F.col("sender_state").isNotNull() &
            F.col("dest_state").isNotNull() &
            (F.upper(F.trim(F.col("sender_state"))) != F.upper(F.trim(F.col("dest_state"))))
        )
        .withColumn("corridor", F.concat_ws(" → ", "sender_state", "dest_state"))
        .withColumn("is_december", (F.col("txn_date") >= "2026-12-01").cast("int"))
        .groupBy("corridor", "sender_state", "dest_state")
        .agg(
            F.count("*").alias("total_transfers"),
            F.sum("amount_ngn").alias("total_amount_ngn"),
            F.sum("is_december").alias("dec_transfers"),
        )
        .orderBy(F.col("total_transfers").desc()))


@dlt.table(
    name="peak_hours",
    comment="Q3: Transaction volume by hour of day in Lagos time (WAT).",
    table_properties={"quality": "gold"}
)
def peak_hours():
    t = dlt.read("transactions")
    return (t
        .withColumn("is_december", (F.col("txn_date") >= "2026-12-01").cast("int"))
        .groupBy("hour_wat")
        .agg(
            F.count("*").alias("total_txns"),
            F.sum("is_december").alias("dec_txns"),
            F.sum("amount_ngn").alias("total_amount_ngn"),
            F.sum(F.when(F.col("status")=="FAILED",1).otherwise(0)).alias("failed_txns"),
            F.round(
                F.sum(F.when(F.col("status")=="FAILED",1).otherwise(0)) / F.count("*") * 100, 2
            ).alias("failure_rate_pct"),
        )
        .orderBy("hour_wat"))


@dlt.table(
    name="suspicious_accounts",
    comment="Q4: Accounts flagged as abusive using documented rules.",
    table_properties={"quality": "gold"}
)
def suspicious_accounts():
    t = dlt.read("transactions")

    # Rule 1: ≥5 failures in a 1-hour window
    r1 = (t.filter(F.col("status") == "FAILED")
           .withColumn("hour_window", F.date_trunc("hour", F.col("created_at_wat")))
           .groupBy("sender_user_id", "hour_window")
           .agg(F.count("*").alias("n"))
           .filter(F.col("n") >= 5)
           .select("sender_user_id", F.lit("many_failed_attempts").alias("flag")))

    # Rule 2: transfer > 2× daily limit
    r2 = (t.filter(
              (F.col("txn_type") == "TRANSFER") &
              F.col("daily_limit_ngn").isNotNull() &
              (F.col("amount_ngn") > F.col("daily_limit_ngn") * 2))
           .select("sender_user_id", F.lit("over_limit_transfer").alias("flag"))
           .distinct())

    # Rule 3: late-night large transfer (01:00–04:00 WAT, >500k NGN)
    r3 = (t.filter(
              F.col("hour_wat").between(1, 3) &
              (F.col("amount_ngn") > 500_000) &
              (F.col("txn_type") == "TRANSFER"))
           .select("sender_user_id", F.lit("late_night_large").alias("flag"))
           .distinct())

    # Rule 4: ≥10 txns in 1 minute
    r4 = (t.withColumn("min_window", F.date_trunc("minute", F.col("created_at_wat")))
           .groupBy("sender_user_id", "min_window")
           .agg(F.count("*").alias("n"))
           .filter(F.col("n") >= 10)
           .select("sender_user_id", F.lit("velocity_spike").alias("flag")))

    all_flags = r1.union(r2).union(r3).union(r4)
    return (all_flags
        .groupBy("sender_user_id")
        .agg(
            F.collect_set("flag").alias("flags"),
            F.count("*").alias("flag_count"),
        )
        .orderBy(F.col("flag_count").desc()))


@dlt.table(
    name="double_charges",
    comment="⭐ Bonus: SUCCESS txn pairs from same wallet, same amount, within 60 seconds.",
    table_properties={"quality": "gold"}
)
def double_charges():
    t = dlt.read("transactions").filter(F.col("status") == "SUCCESS")
    t1 = t.alias("t1")
    t2 = t.alias("t2")
    return (t1.join(t2,
            (F.col("t1.sender_wallet_id") == F.col("t2.sender_wallet_id")) &
            (F.col("t1.amount_ngn") == F.col("t2.amount_ngn")) &
            (F.col("t1.txn_id") != F.col("t2.txn_id")) &
            (F.abs(F.unix_timestamp("t2.created_at_wat") -
                   F.unix_timestamp("t1.created_at_wat")) <= 60) &
            (F.col("t1.txn_id") < F.col("t2.txn_id")))
        .select(
            F.col("t1.sender_wallet_id"),
            F.col("t1.txn_id").alias("txn_id_1"),
            F.col("t2.txn_id").alias("txn_id_2"),
            F.col("t1.amount_ngn"),
            F.col("t1.created_at_wat").alias("time_1"),
            F.col("t2.created_at_wat").alias("time_2"),
            F.abs(F.unix_timestamp("t2.created_at_wat") -
                  F.unix_timestamp("t1.created_at_wat")).alias("seconds_apart"),
        ))


@dlt.table(
    name="failed_but_debited",
    comment="⭐ Bonus: FAILED transactions where the customer's wallet was actually debited.",
    table_properties={"quality": "gold"}
)
def failed_but_debited():
    t = dlt.read("transactions")
    return (t
        .filter((F.col("status") == "FAILED") & (F.col("wallet_debited") == "Y"))
        .select("txn_id", "sender_user_id", "sender_wallet_id",
                "amount_ngn", "bank_name", "failure_reason_desc",
                "failure_reason_category", "failure_is_retryable",
                "created_at_wat", "txn_date"))
