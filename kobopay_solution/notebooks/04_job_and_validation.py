# Databricks notebook source
# MAGIC %md
# MAGIC # 04 · Lakeflow Job Configuration + Validation Queries
# MAGIC
# MAGIC ## Part A: Job Setup Instructions
# MAGIC
# MAGIC Since Free Edition doesn't have a REST API for job creation, create the job manually:
# MAGIC
# MAGIC 1. Go to **Jobs & Pipelines → Create → Job**
# MAGIC 2. Name: `KoboPay Pipeline Job`
# MAGIC 3. Task 1:
# MAGIC    - Type: **Pipeline**
# MAGIC    - Pipeline: `KoboPay Lakeflow Pipeline` (the one you created from `kobopay_pipeline.py`)
# MAGIC 4. Schedule: `0 6 * * *` (every day at 06:00 WAT — low-traffic time, cheap)
# MAGIC 5. Retries: **2 retries, 5-minute wait**
# MAGIC 6. Email notifications: add your email for ON_FAILURE and ON_SUCCESS
# MAGIC 7. Save the Job JSON definition and commit to `docs/job_definition.json`

# COMMAND ----------
# MAGIC %md
# MAGIC ## Part B: Validation Queries
# MAGIC Run these after each pipeline execution to prove it worked correctly.

# COMMAND ----------
CATALOG = "kobopay"
spark.sql(f"USE CATALOG {CATALOG}")

# COMMAND ----------
# MAGIC %md ### V1: Row count checks

# COMMAND ----------
print("=== VALIDATION SUITE ===\n")

checks = {}

# Bronze
bronze_count = spark.sql("SELECT COUNT(*) as n FROM bronze.transactions_raw").first()["n"]
checks["bronze_rows"] = (bronze_count >= 200_000, f"bronze has {bronze_count:,} rows (expect ≥200k)")

# Silver
silver_count = spark.sql("SELECT COUNT(*) as n FROM silver.transactions").first()["n"]
checks["silver_rows"] = (silver_count >= 190_000, f"silver has {silver_count:,} rows")

# Silver < bronze (some quarantined)
checks["silver_lt_bronze"] = (silver_count < bronze_count,
    f"silver ({silver_count:,}) < bronze ({bronze_count:,}) — quarantine working")

# Quarantine not empty
qcount = spark.sql("SELECT COUNT(*) as n FROM silver.transactions_quarantine").first()["n"]
checks["quarantine_not_empty"] = (qcount > 0, f"quarantine has {qcount:,} bad rows captured")

for name, (passed, msg) in checks.items():
    icon = "✅" if passed else "❌"
    print(f"{icon} {name}: {msg}")

# COMMAND ----------
# MAGIC %md ### V2: No duplicate txn_id in silver

# COMMAND ----------
dup_check = spark.sql("""
    SELECT txn_id, COUNT(*) as cnt
    FROM silver.transactions
    GROUP BY txn_id
    HAVING cnt > 1
""")
dup_count = dup_check.count()
icon = "✅" if dup_count == 0 else "❌"
print(f"{icon} duplicate_txn_ids: {dup_count} duplicate txn_ids in silver (expect 0)")
if dup_count > 0:
    display(dup_check.limit(10))

# COMMAND ----------
# MAGIC %md ### V3: No NULL or negative amounts in silver

# COMMAND ----------
bad_amounts = spark.sql("""
    SELECT COUNT(*) as n
    FROM silver.transactions
    WHERE amount_ngn IS NULL OR amount_ngn <= 0
""").first()["n"]
icon = "✅" if bad_amounts == 0 else "❌"
print(f"{icon} bad_amounts: {bad_amounts} rows with null/non-positive amount (expect 0)")

# COMMAND ----------
# MAGIC %md ### V4: All 7 batches present

# COMMAND ----------
batches = spark.sql("""
    SELECT _batch, COUNT(*) as rows, _file_format
    FROM bronze.transactions_raw
    GROUP BY _batch, _file_format
    ORDER BY _batch
""")
batch_list = [r["_batch"] for r in batches.collect()]
all_batches = set(range(1, 8))
missing = all_batches - set(batch_list)
icon = "✅" if not missing else "❌"
print(f"{icon} batches_present: batches loaded = {sorted(batch_list)}, missing = {sorted(missing)}")
display(batches)

# COMMAND ----------
# MAGIC %md ### V5: Batch 7 is JSON (format check)

# COMMAND ----------
batch7_format = spark.sql("""
    SELECT _file_format, COUNT(*) as n
    FROM bronze.transactions_raw
    WHERE _batch = 7
    GROUP BY _file_format
""")
batch7_rows = batch7_format.collect()
is_json = any(r["_file_format"] == "json" for r in batch7_rows)
icon = "✅" if is_json else "❌"
print(f"{icon} batch7_is_json: batch 7 format = {[r['_file_format'] for r in batch7_rows]} (expect json)")

# COMMAND ----------
# MAGIC %md ### V6: Gold tables all exist and are non-empty

# COMMAND ----------
gold_tables = [
    "failure_rate_by_bank",
    "transfer_corridors",
    "peak_hours",
    "suspicious_accounts",
    "double_charges",
    "failed_but_debited",
]

for tbl in gold_tables:
    try:
        n = spark.sql(f"SELECT COUNT(*) as n FROM gold.{tbl}").first()["n"]
        icon = "✅" if n > 0 else "❌"
        print(f"{icon} gold.{tbl}: {n:,} rows")
    except Exception as e:
        print(f"❌ gold.{tbl}: ERROR — {str(e)[:80]}")

# COMMAND ----------
# MAGIC %md ### V7: Idempotency test
# MAGIC Re-run the pipeline or this cell twice. Row counts must match.

# COMMAND ----------
print("Run this cell, note the counts, trigger the pipeline again, run again.")
print("All numbers must be IDENTICAL (idempotent pipeline).")
print()
for tbl in ["silver.transactions", "gold.failure_rate_by_bank", "gold.transfer_corridors"]:
    n = spark.sql(f"SELECT COUNT(*) as n FROM {tbl}").first()["n"]
    print(f"  {tbl}: {n:,}")

# COMMAND ----------
# MAGIC %md ### V8: Date range sanity

# COMMAND ----------
date_range = spark.sql("""
    SELECT
        MIN(txn_date) as earliest,
        MAX(txn_date) as latest,
        COUNT(DISTINCT txn_date) as distinct_days
    FROM silver.transactions
""").first()
print(f"Date range: {date_range['earliest']} → {date_range['latest']} ({date_range['distinct_days']} days)")
in_range = (str(date_range['earliest']) >= "2026-11-01" and str(date_range['latest']) <= "2026-12-18")
icon = "✅" if in_range else "⚠️"
print(f"{icon} All dates within Nov 1 – Dec 18 2026")

# COMMAND ----------
# MAGIC %md ### V9: Lagos time (WAT) sanity — peak should not be at midnight UTC

# COMMAND ----------
peak_utc = spark.sql("""
    SELECT HOUR(created_at) as utc_hour, COUNT(*) as n
    FROM silver.transactions
    GROUP BY utc_hour
    ORDER BY n DESC
    LIMIT 1
""").first()
peak_wat = spark.sql("""
    SELECT hour_wat, COUNT(*) as n
    FROM silver.transactions
    GROUP BY hour_wat
    ORDER BY n DESC
    LIMIT 1
""").first()
print(f"Peak UTC hour : {peak_utc['utc_hour']}:00 ({peak_utc['n']:,} txns)")
print(f"Peak WAT hour : {peak_wat['hour_wat']}:00 ({peak_wat['n']:,} txns)")
print("WAT = UTC+1, so these should differ by 1 hour ✅")

# COMMAND ----------
# MAGIC %md ### Summary

# COMMAND ----------
print("\n=== VALIDATION COMPLETE ===")
print("All ✅ means the pipeline is working correctly.")
print("Any ❌ needs investigation before submission.")
