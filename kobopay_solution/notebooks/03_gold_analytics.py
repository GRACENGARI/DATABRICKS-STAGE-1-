# Databricks notebook source
# MAGIC %md
# MAGIC # 03 · Gold Layer — Board Analytics
# MAGIC Answers all four board questions, plus two bonus questions.
# MAGIC All gold tables read from `silver.transactions`.
# MAGIC
# MAGIC | Gold table | Board question |
# MAGIC |---|---|
# MAGIC | `gold.failure_rate_by_bank` | Q1: Which banks fail most? |
# MAGIC | `gold.transfer_corridors` | Q2: Top sender→receiver state routes |
# MAGIC | `gold.peak_hours` | Q3: Busiest hours in Lagos time |
# MAGIC | `gold.suspicious_accounts` | Q4: Accounts flagged as abusive |
# MAGIC | `gold.double_charges` | ⭐ Bonus: customers charged twice |
# MAGIC | `gold.failed_but_debited` | ⭐ Bonus: money lost on failed transactions |

# COMMAND ----------
CATALOG = "kobopay"
spark.sql(f"USE CATALOG {CATALOG}")

from pyspark.sql import functions as F
from pyspark.sql.window import Window

silver = spark.table("silver.transactions")

# Festive rush definition: 1–18 Dec 2026
FESTIVE_START = "2026-12-01"
FESTIVE_END   = "2026-12-18"

# COMMAND ----------
# MAGIC %md ## Q1 · Failure rate by bank (with December trend)

# COMMAND ----------
# Valid transaction = positive amount, not a duplicate (already done in silver)
q1 = (silver
    .filter(F.col("bank_name").isNotNull())
    .withColumn("is_failed",   (F.col("status") == "FAILED").cast("int"))
    .withColumn("is_december", (F.col("txn_date") >= FESTIVE_START).cast("int"))
    .groupBy("bank_name")
    .agg(
        F.count("*").alias("total_txns"),
        F.sum("is_failed").alias("failed_txns"),
        F.round(F.sum("is_failed") / F.count("*") * 100, 2).alias("failure_rate_pct"),
        # December sub-breakdown
        F.sum(F.when(F.col("is_december") == 1, 1).otherwise(0)).alias("dec_total"),
        F.sum(F.when((F.col("is_december") == 1) & (F.col("is_failed") == 1), 1).otherwise(0)).alias("dec_failed"),
        F.round(
            F.sum(F.when((F.col("is_december") == 1) & (F.col("is_failed") == 1), 1).otherwise(0)) /
            F.nullif(F.sum(F.when(F.col("is_december") == 1, 1).otherwise(0)), 0) * 100, 2
        ).alias("dec_failure_rate_pct"),
        # Top failure reasons
        F.first(F.col("failure_reason_desc"), ignorenulls=True).alias("top_failure_reason"),
    )
    .withColumn("failure_rank", F.rank().over(Window.orderBy(F.col("failure_rate_pct").desc())))
    .orderBy("failure_rank")
)

(q1.write.format("delta").mode("overwrite")
    .saveAsTable(f"{CATALOG}.gold.failure_rate_by_bank"))
spark.sql(f"COMMENT ON TABLE gold.failure_rate_by_bank IS 'Q1: Failed transaction rate per bank, overall and December. Higher = worse.'")
print("Q1 done:", q1.count(), "banks")

# COMMAND ----------
# MAGIC %md ## Q1b · Failure reasons breakdown (why do transactions fail?)

# COMMAND ----------
q1b = (silver
    .filter((F.col("status") == "FAILED") & F.col("failure_reason_desc").isNotNull())
    .groupBy("failure_reason_code", "failure_reason_desc", "failure_reason_category", "failure_is_retryable")
    .agg(F.count("*").alias("count"))
    .orderBy(F.col("count").desc())
)
(q1b.write.format("delta").mode("overwrite")
    .saveAsTable(f"{CATALOG}.gold.failure_reasons_breakdown"))
print("Q1b done:", q1b.count(), "reason codes")

# COMMAND ----------
# MAGIC %md ## Q2 · Top transfer corridors (sender state → dest_state)

# COMMAND ----------
q2_base = (silver
    .filter(
        (F.col("txn_type") == "TRANSFER") &
        (F.col("status") == "SUCCESS") &
        F.col("sender_state").isNotNull() &
        F.col("dest_state").isNotNull() &
        # Exclude same-state (intra-state) per the brief
        (F.upper(F.trim(F.col("sender_state"))) != F.upper(F.trim(F.col("dest_state"))))
    )
    .withColumn("corridor", F.concat_ws(" → ", F.col("sender_state"), F.col("dest_state")))
    .withColumn("is_december", (F.col("txn_date") >= FESTIVE_START).cast("int"))
)

q2 = (q2_base
    .groupBy("corridor", "sender_state", "dest_state")
    .agg(
        F.count("*").alias("total_transfers"),
        F.sum(F.col("amount_ngn")).alias("total_amount_ngn"),
        F.sum("is_december").alias("dec_transfers"),
        F.sum(F.when(F.col("is_december") == 1, F.col("amount_ngn")).otherwise(0)).alias("dec_amount_ngn"),
        F.round(
            F.sum("is_december") / F.count("*") * 100, 1
        ).alias("dec_pct_of_corridor"),
    )
    .withColumn("corridor_rank", F.rank().over(Window.orderBy(F.col("total_transfers").desc())))
    .orderBy("corridor_rank")
)

(q2.write.format("delta").mode("overwrite")
    .saveAsTable(f"{CATALOG}.gold.transfer_corridors"))
spark.sql("COMMENT ON TABLE gold.transfer_corridors IS 'Q2: Busiest sender_state → dest_state transfer routes. December column shows festive rush change.'")
print("Q2 done:", q2.count(), "corridors")

# COMMAND ----------
# MAGIC %md ## Q3 · Peak hours (Lagos time / WAT)

# COMMAND ----------
q3 = (silver
    .withColumn("is_december", (F.col("txn_date") >= FESTIVE_START).cast("int"))
    .groupBy("hour_wat")
    .agg(
        F.count("*").alias("total_txns"),
        F.sum("is_december").alias("dec_txns"),
        F.sum(F.col("amount_ngn")).alias("total_amount_ngn"),
        F.sum(F.when(F.col("status") == "FAILED", 1).otherwise(0)).alias("failed_txns"),
        F.round(
            F.sum(F.when(F.col("status") == "FAILED", 1).otherwise(0)) / F.count("*") * 100, 2
        ).alias("failure_rate_pct"),
    )
    .orderBy("hour_wat")
)

(q3.write.format("delta").mode("overwrite")
    .saveAsTable(f"{CATALOG}.gold.peak_hours"))
spark.sql("COMMENT ON TABLE gold.peak_hours IS 'Q3: Transaction volume and failure rate by hour of day in Lagos time (WAT = UTC+1).'")
print("Q3 done: 24 hours")

# COMMAND ----------
# MAGIC %md ## Q4 · Suspicious accounts
# MAGIC **Rules (documented):**
# MAGIC 1. ≥ 5 failed transactions within any 1-hour window → `many_failed_attempts`
# MAGIC 2. Single transfer amount > 2× the sender's `daily_limit_ngn` → `over_limit_transfer`
# MAGIC 3. Transaction between 01:00–04:00 WAT AND amount > 500,000 NGN → `late_night_large`
# MAGIC 4. Same sender, 10+ transactions in a single minute → `velocity_spike`

# COMMAND ----------
# Rule 1: many failed attempts (sliding window via self-join is expensive; use tumbling hour)
failed_per_hour = (silver
    .filter(F.col("status") == "FAILED")
    .withColumn("hour_window", F.date_trunc("hour", F.col("created_at_wat")))
    .groupBy("sender_user_id", "hour_window")
    .agg(F.count("*").alias("failed_in_hour"))
    .filter(F.col("failed_in_hour") >= 5)
    .select("sender_user_id", F.lit("many_failed_attempts").alias("flag"),
            F.col("failed_in_hour").alias("flag_value").cast("string"))
)

# Rule 2: over-limit transfer
over_limit = (silver
    .filter(
        (F.col("txn_type") == "TRANSFER") &
        F.col("daily_limit_ngn").isNotNull() &
        (F.col("amount_ngn") > F.col("daily_limit_ngn") * 2)
    )
    .select("sender_user_id", F.lit("over_limit_transfer").alias("flag"),
            F.concat(F.lit("amount="), F.col("amount_ngn").cast("string"),
                     F.lit(" limit="), F.col("daily_limit_ngn").cast("string")).alias("flag_value"))
    .distinct()
)

# Rule 3: late-night large transfer
late_night = (silver
    .filter(
        F.col("hour_wat").between(1, 3) &
        (F.col("amount_ngn") > 500_000) &
        (F.col("txn_type") == "TRANSFER")
    )
    .select("sender_user_id", F.lit("late_night_large").alias("flag"),
            F.concat(F.lit("hour="), F.col("hour_wat").cast("string"),
                     F.lit(" amount="), F.col("amount_ngn").cast("string")).alias("flag_value"))
    .distinct()
)

# Rule 4: velocity spike
velocity = (silver
    .withColumn("minute_window", F.date_trunc("minute", F.col("created_at_wat")))
    .groupBy("sender_user_id", "minute_window")
    .agg(F.count("*").alias("txns_in_minute"))
    .filter(F.col("txns_in_minute") >= 10)
    .select("sender_user_id", F.lit("velocity_spike").alias("flag"),
            F.col("txns_in_minute").cast("string").alias("flag_value"))
)

q4 = failed_per_hour.union(over_limit).union(late_night).union(velocity)
q4_summary = (q4
    .groupBy("sender_user_id")
    .agg(
        F.collect_set("flag").alias("flags"),
        F.count("*").alias("flag_count")
    )
    .orderBy(F.col("flag_count").desc())
)

(q4_summary.write.format("delta").mode("overwrite")
    .saveAsTable(f"{CATALOG}.gold.suspicious_accounts"))
spark.sql("""COMMENT ON TABLE gold.suspicious_accounts IS
    'Q4: Accounts flagged as potentially abusive.
     Rules: (1) ≥5 fails in 1 hour, (2) transfer > 2× daily limit,
     (3) transfer >500k NGN between 01:00-04:00 WAT, (4) ≥10 txns in 1 minute.'""")
print("Q4 done:", q4_summary.count(), "suspicious accounts")

# COMMAND ----------
# MAGIC %md ## ⭐ Bonus 1 · Double charges
# MAGIC Definition: same `sender_wallet_id` + same `amount_ngn` + status = `SUCCESS`
# MAGIC within **60 seconds** of each other. Keep both rows as a pair.

# COMMAND ----------
from pyspark.sql.window import Window

success_txns = silver.filter(F.col("status") == "SUCCESS").select(
    "txn_id", "sender_wallet_id", "amount_ngn", "created_at_wat"
)

# Self-join: find pairs where timestamps are within 60 s
t1 = success_txns.alias("t1")
t2 = success_txns.alias("t2")

double_charges = (
    t1.join(t2,
        (F.col("t1.sender_wallet_id") == F.col("t2.sender_wallet_id")) &
        (F.col("t1.amount_ngn")       == F.col("t2.amount_ngn")) &
        (F.col("t1.txn_id")           != F.col("t2.txn_id")) &
        (F.abs(
            F.unix_timestamp(F.col("t2.created_at_wat")) -
            F.unix_timestamp(F.col("t1.created_at_wat"))
        ) <= 60) &
        (F.col("t1.txn_id") < F.col("t2.txn_id"))   # avoid duplicate pairs
    )
    .select(
        F.col("t1.sender_wallet_id"),
        F.col("t1.txn_id").alias("txn_id_1"),
        F.col("t2.txn_id").alias("txn_id_2"),
        F.col("t1.amount_ngn"),
        F.col("t1.created_at_wat").alias("txn_1_time"),
        F.col("t2.created_at_wat").alias("txn_2_time"),
        F.abs(
            F.unix_timestamp(F.col("t2.created_at_wat")) -
            F.unix_timestamp(F.col("t1.created_at_wat"))
        ).alias("seconds_apart"),
    )
)

double_summary = double_charges.agg(
    F.count("*").alias("double_charge_pairs"),
    F.sum("amount_ngn").alias("total_duplicate_amount_ngn"),
    F.countDistinct("sender_wallet_id").alias("affected_wallets"),
)

(double_charges.write.format("delta").mode("overwrite")
    .saveAsTable(f"{CATALOG}.gold.double_charges"))
spark.sql("COMMENT ON TABLE gold.double_charges IS '⭐ Bonus: Pairs of SUCCESS transactions from same wallet, same amount, within 60 seconds.'")

print("⭐ Double charges:")
display(double_summary)

# COMMAND ----------
# MAGIC %md ## ⭐ Bonus 2 · Failed but debited
# MAGIC Transactions where `wallet_debited = 'Y'` but `status = 'FAILED'`

# COMMAND ----------
q_bonus2 = (silver
    .filter((F.col("status") == "FAILED") & (F.col("wallet_debited") == "Y"))
    .select(
        "txn_id", "sender_user_id", "sender_wallet_id", "amount_ngn",
        "bank_name", "failure_reason_desc", "failure_reason_category",
        "failure_is_retryable", "created_at_wat", "txn_date"
    )
)

failed_debited_summary = q_bonus2.agg(
    F.count("*").alias("failed_but_debited_count"),
    F.sum("amount_ngn").alias("total_lost_ngn"),
    F.countDistinct("sender_user_id").alias("affected_customers"),
    F.countDistinct("bank_name").alias("banks_involved"),
)

(q_bonus2.write.format("delta").mode("overwrite")
    .saveAsTable(f"{CATALOG}.gold.failed_but_debited"))
spark.sql("COMMENT ON TABLE gold.failed_but_debited IS '⭐ Bonus: Transactions that FAILED but wallet was debited. Amount represents money lost by customers.'")

print("⭐ Failed but debited:")
display(failed_debited_summary)

# COMMAND ----------
# MAGIC %md ## Final summary for the board

# COMMAND ----------
print("=" * 60)
print("BOARD SUMMARY")
print("=" * 60)

worst_bank = spark.sql("SELECT bank_name, failure_rate_pct FROM gold.failure_rate_by_bank LIMIT 1").first()
top_corridor = spark.sql("SELECT corridor, total_transfers FROM gold.transfer_corridors LIMIT 1").first()
peak_hour = spark.sql("SELECT hour_wat, total_txns FROM gold.peak_hours ORDER BY total_txns DESC LIMIT 1").first()
suspicious = spark.sql("SELECT COUNT(*) as n FROM gold.suspicious_accounts").first()
dc = spark.sql("SELECT double_charge_pairs, total_duplicate_amount_ngn FROM (SELECT COUNT(*) as double_charge_pairs, SUM(amount_ngn) as total_duplicate_amount_ngn FROM gold.double_charges)").first()
fbd = spark.sql("SELECT failed_but_debited_count, total_lost_ngn FROM (SELECT COUNT(*) as failed_but_debited_count, SUM(amount_ngn) as total_lost_ngn FROM gold.failed_but_debited)").first()

print(f"Q1  Worst bank            : {worst_bank['bank_name']} ({worst_bank['failure_rate_pct']}% failure rate)")
print(f"Q2  Top corridor          : {top_corridor['corridor']} ({top_corridor['total_transfers']:,} transfers)")
print(f"Q3  Peak hour (WAT)       : {peak_hour['hour_wat']}:00 ({peak_hour['total_txns']:,} transactions)")
print(f"Q4  Suspicious accounts   : {suspicious['n']:,}")
print(f"⭐  Double charges        : {dc['double_charge_pairs']:,} pairs (₦{dc['total_duplicate_amount_ngn']:,.0f})")
print(f"⭐  Failed+debited        : {fbd['failed_but_debited_count']:,} txns (₦{fbd['total_lost_ngn']:,.0f} lost)")
