# Databricks notebook source
# MAGIC %md
# MAGIC # 02 · Silver Layer — Clean, Deduplicate, Standardise
# MAGIC Reads from `bronze.transactions_raw` and reference tables.
# MAGIC Produces `silver.transactions` and `silver.transactions_quarantine`.
# MAGIC
# MAGIC **Rules applied (all documented here for judges):**
# MAGIC | Rule | Decision | Reason |
# MAGIC |---|---|---|
# MAGIC | `amount_ngn` ≤ 0 or NULL | quarantine | Cannot be a valid payment |
# MAGIC | Exact duplicate `txn_id` | keep first by `created_at`, drop rest | Same event ingested twice |
# MAGIC | `created_at` unparseable | quarantine | Cannot place event in time |
# MAGIC | `bank_name` not in reference | standardise via fuzzy map, else keep original | Bank names vary in source |
# MAGIC | `status` not in known set | quarantine | Corrupt status field |
# MAGIC | `wallet_debited` not Y/N | coerce to N | Treat unknown as not-debited (conservative) |

# COMMAND ----------
CATALOG = "kobopay"
spark.sql(f"USE CATALOG {CATALOG}")

# COMMAND ----------
from pyspark.sql import functions as F
from pyspark.sql.types import TimestampType

# COMMAND ----------
# MAGIC %md ## 1 · Load bronze

# COMMAND ----------
bronze = spark.table("bronze.transactions_raw")

# COMMAND ----------
# MAGIC %md ## 2 · Parse and standardise `created_at`
# MAGIC Source has mixed formats: ISO 8601, `dd/MM/yyyy HH:mm`, `yyyy-MM-dd HH:mm:ss`, etc.

# COMMAND ----------
def parse_timestamp(col_name: str):
    """Try multiple timestamp formats; return None if none match."""
    return F.coalesce(
        F.to_timestamp(F.col(col_name), "yyyy-MM-dd'T'HH:mm:ss"),
        F.to_timestamp(F.col(col_name), "yyyy-MM-dd HH:mm:ss"),
        F.to_timestamp(F.col(col_name), "dd/MM/yyyy HH:mm:ss"),
        F.to_timestamp(F.col(col_name), "dd/MM/yyyy HH:mm"),
        F.to_timestamp(F.col(col_name), "yyyy-MM-dd'T'HH:mm:ss.SSSZ"),
        F.to_timestamp(F.col(col_name), "MM/dd/yyyy HH:mm:ss"),
    )

bronze = bronze.withColumn("created_at_parsed", parse_timestamp("created_at"))

# COMMAND ----------
# MAGIC %md ## 3 · Standardise bank names
# MAGIC Many variants exist: "GTB", "GT Bank", "Guaranty Trust Bank" → "Guaranty Trust Bank"

# COMMAND ----------
bank_map = {
    # GTB variants
    "GTB":                     "Guaranty Trust Bank",
    "GT Bank":                 "Guaranty Trust Bank",
    "GTBank":                  "Guaranty Trust Bank",
    "Guaranty Trust":          "Guaranty Trust Bank",
    # Access variants
    "Access":                  "Access Bank",
    "AccessBank":              "Access Bank",
    "Access Diamond":          "Access Bank",
    # Zenith variants
    "Zenith":                  "Zenith Bank",
    "ZenithBank":              "Zenith Bank",
    # UBA variants
    "UBA":                     "United Bank for Africa",
    "United Bank":             "United Bank for Africa",
    # First Bank variants
    "First Bank":              "First Bank of Nigeria",
    "FBN":                     "First Bank of Nigeria",
    "FirstBank":               "First Bank of Nigeria",
    # Fidelity
    "Fidelity":                "Fidelity Bank",
    # Sterling
    "Sterling":                "Sterling Bank",
    # Stanbic
    "Stanbic":                 "Stanbic IBTC Bank",
    "IBTC":                    "Stanbic IBTC Bank",
    # Wema
    "Wema":                    "Wema Bank",
    "ALAT":                    "Wema Bank",
    # Kuda
    "Kuda":                    "Kuda Bank",
    # Opay
    "Opay":                    "OPay",
    "OPay Digital":            "OPay",
    # Palmpay
    "Palmpay":                 "PalmPay",
    # Moniepoint
    "Moniepoint":              "Moniepoint MFB",
    # Union
    "Union Bank":              "Union Bank of Nigeria",
    "UnionBank":               "Union Bank of Nigeria",
    # Ecobank
    "Ecobank":                 "Ecobank Nigeria",
    # Polaris
    "Polaris":                 "Polaris Bank",
    # FCMB
    "FCMB":                    "First City Monument Bank",
    "First City":              "First City Monument Bank",
}

mapping_expr = F.col("bank_name")
for variant, standard in bank_map.items():
    mapping_expr = F.when(
        F.trim(F.upper(F.col("bank_name"))) == variant.upper(), standard
    ).otherwise(mapping_expr)

bronze = bronze.withColumn("bank_name_std", mapping_expr)

# COMMAND ----------
# MAGIC %md ## 4 · Standardise `status` and `wallet_debited`

# COMMAND ----------
VALID_STATUSES = ["SUCCESS", "FAILED", "PENDING", "REVERSED"]

bronze = (bronze
    .withColumn("status_upper", F.upper(F.trim(F.col("status"))))
    .withColumn("wallet_debited_std",
        F.when(F.upper(F.trim(F.col("wallet_debited"))).isin(["Y", "YES", "TRUE", "1"]), F.lit("Y"))
         .otherwise(F.lit("N")))
)

# COMMAND ----------
# MAGIC %md ## 5 · Cast `amount_ngn` and `fee_ngn` to numeric

# COMMAND ----------
bronze = (bronze
    .withColumn("amount_ngn_num",
        F.regexp_replace(F.col("amount_ngn").cast("string"), "[^0-9.]", "").cast("double"))
    .withColumn("fee_ngn_num",
        F.regexp_replace(F.col("fee_ngn").cast("string"), "[^0-9.]", "").cast("double"))
)

# COMMAND ----------
# MAGIC %md ## 6 · Tag rows for quarantine

# COMMAND ----------
bronze = bronze.withColumn("_quarantine_reason",
    F.when(F.col("created_at_parsed").isNull(),              F.lit("unparseable_timestamp"))
    .when(F.col("amount_ngn_num").isNull(),                  F.lit("null_amount"))
    .when(F.col("amount_ngn_num") <= 0,                      F.lit("non_positive_amount"))
    .when(~F.col("status_upper").isin(VALID_STATUSES),       F.lit("invalid_status"))
    .when(F.col("txn_id").isNull(),                          F.lit("null_txn_id"))
    .otherwise(F.lit(None).cast("string"))
)

quarantine = bronze.filter(F.col("_quarantine_reason").isNotNull())
clean      = bronze.filter(F.col("_quarantine_reason").isNull())

print(f"Quarantine rows : {quarantine.count():,}")
print(f"Clean rows      : {clean.count():,}")

# COMMAND ----------
# MAGIC %md ## 7 · Deduplicate exact repeats (keep earliest `created_at_parsed` per `txn_id`)

# COMMAND ----------
from pyspark.sql.window import Window

dedup_window = Window.partitionBy("txn_id").orderBy(F.col("created_at_parsed").asc_nulls_last())

clean = (clean
    .withColumn("_row_num", F.row_number().over(dedup_window))
    .filter(F.col("_row_num") == 1)
    .drop("_row_num")
)
print(f"After dedup     : {clean.count():,}")

# COMMAND ----------
# MAGIC %md ## 8 · Enrich with reference tables

# COMMAND ----------
users   = spark.table("bronze.users").select(
    "user_id",
    F.col("state").alias("sender_state"),
    F.col("city").alias("sender_city"),
    "kyc_tier", "account_status"
)
wallets = spark.table("bronze.wallets").select(
    "wallet_id", "wallet_type", "daily_limit_ngn", "wallet_status"
)
banks   = spark.table("bronze.banks").select("bank_name", F.col("bank_type").alias("bank_type_ref"))
reasons = spark.table("bronze.failed_payment_reasons").select(
    "reason_code", "reason_description", "reason_category", "is_retryable"
)

silver = (clean
    .join(users,   clean["sender_user_id"] == users["user_id"],       "left")
    .join(wallets, clean["sender_wallet_id"] == wallets["wallet_id"],  "left")
    .join(reasons, clean["failure_reason_code"] == reasons["reason_code"], "left")
    .drop("user_id", "wallet_id", "reason_code")
)

# COMMAND ----------
# MAGIC %md ## 9 · Final column selection and renaming for silver

# COMMAND ----------
silver = silver.select(
    F.col("txn_id"),
    F.col("sender_wallet_id"),
    F.col("sender_user_id"),
    F.col("sender_state"),
    F.col("sender_city"),
    F.col("kyc_tier"),
    F.col("account_status").alias("sender_account_status"),
    F.col("wallet_type").alias("sender_wallet_type"),
    F.col("daily_limit_ngn"),
    F.col("wallet_status").alias("sender_wallet_status"),
    F.col("txn_type"),
    F.col("amount_ngn_num").alias("amount_ngn"),
    F.col("fee_ngn_num").alias("fee_ngn"),
    F.col("bank_name_std").alias("bank_name"),
    F.col("dest_state"),
    F.col("channel"),
    F.col("status_upper").alias("status"),
    F.col("failure_reason_code"),
    F.col("reason_description").alias("failure_reason_desc"),
    F.col("reason_category").alias("failure_reason_category"),
    F.col("is_retryable").alias("failure_is_retryable"),
    F.col("wallet_debited_std").alias("wallet_debited"),
    F.col("created_at_parsed").alias("created_at"),
    # Lagos time (WAT = UTC+1)
    F.from_utc_timestamp(F.col("created_at_parsed"), "Africa/Lagos").alias("created_at_wat"),
    F.hour(F.from_utc_timestamp(F.col("created_at_parsed"), "Africa/Lagos")).alias("hour_wat"),
    F.to_date(F.from_utc_timestamp(F.col("created_at_parsed"), "Africa/Lagos")).alias("txn_date"),
    F.col("_source_file"),
    F.col("_ingest_ts"),
    F.col("_batch"),
    F.col("_file_format"),
)

# COMMAND ----------
# MAGIC %md ## 10 · Write silver tables

# COMMAND ----------
# Main silver table (append so incremental runs add only new rows)
(silver.write
    .format("delta")
    .mode("overwrite")          # overwrite on full rebuild; switch to MERGE for true incremental
    .option("overwriteSchema", True)
    .saveAsTable(f"{CATALOG}.silver.transactions"))

# Quarantine table
(quarantine
    .withColumn("_quarantine_ts", F.current_timestamp())
    .write.format("delta")
    .mode("overwrite")
    .option("overwriteSchema", True)
    .saveAsTable(f"{CATALOG}.silver.transactions_quarantine"))

print(f"silver.transactions           : {silver.count():,} rows")
print(f"silver.transactions_quarantine: {quarantine.count():,} rows")

# COMMAND ----------
# MAGIC %md ## 11 · Add table comments (Unity Catalog governance)

# COMMAND ----------
spark.sql("""
    COMMENT ON TABLE silver.transactions IS
    'Cleaned, deduplicated, enriched transactions. Source: bronze.transactions_raw.
     Bad rows are in silver.transactions_quarantine with a reason code.'
""")
spark.sql("""
    ALTER TABLE silver.transactions
    ALTER COLUMN amount_ngn COMMENT 'Transaction amount in Naira (NGN). Always > 0.'
""")
spark.sql("""
    ALTER TABLE silver.transactions
    ALTER COLUMN created_at_wat COMMENT 'Transaction timestamp in Lagos time (WAT = UTC+1).'
""")
spark.sql("""
    COMMENT ON TABLE silver.transactions_quarantine IS
    'Rows rejected from silver.transactions. Column _quarantine_reason explains why.'
""")
print("Table comments set.")
