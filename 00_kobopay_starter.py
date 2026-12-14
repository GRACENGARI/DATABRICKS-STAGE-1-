# Databricks notebook source
# MAGIC %md
# MAGIC # LDUG HackDecember 2026: Save Christmas at KoboPay 🎄
# MAGIC ### Starter notebook: get the raw files in, then take it from there
# MAGIC
# MAGIC This notebook only does the **boring first 10 minutes** for you:
# MAGIC 1. creates a catalog, a schema and a **volume** (a Unity Catalog folder for raw files)
# MAGIC 2. tells you how to upload the KoboPay files
# MAGIC 3. lists the files and peeks at them
# MAGIC
# MAGIC Everything after that (bronze/silver/gold, Lakeflow pipeline, data quality, Job, dashboard) is **your mission**. 🚀
# MAGIC
# MAGIC **How to use:** Workspace → *Import* this file (it is a Databricks notebook in `.py` format), attach to **Serverless** compute, run cell by cell.
# MAGIC Docs: [Unity Catalog volumes](https://docs.databricks.com/aws/en/volumes/) · [Work with files in volumes](https://docs.databricks.com/aws/en/ingestion/file-upload/upload-to-volume)

# COMMAND ----------

# MAGIC %md
# MAGIC ## Step 1: Pick names
# MAGIC Change `CATALOG` if you like. Keep the schema and volume names, so your teammates and the judges can follow your project.

# COMMAND ----------

CATALOG = "kobopay"          # try your own catalog first; the fallback below uses your default catalog
SCHEMA  = "raw"              # landing area for the raw files (your bronze/silver/gold schemas are up to you)
VOLUME  = "landing"

# COMMAND ----------

# MAGIC %md
# MAGIC ## Step 2: Create the catalog, schema and volume
# MAGIC If creating a catalog is not allowed in your workspace, the code falls back to your current default catalog.

# COMMAND ----------

try:
    spark.sql(f"CREATE CATALOG IF NOT EXISTS {CATALOG}")
except Exception as e:
    print("Could not create a catalog, using the default one instead.\n", str(e)[:200])
    CATALOG = spark.sql("SELECT current_catalog()").first()[0]

spark.sql(f"CREATE SCHEMA IF NOT EXISTS {CATALOG}.{SCHEMA}")
spark.sql(f"CREATE VOLUME IF NOT EXISTS {CATALOG}.{SCHEMA}.{VOLUME}")

BASE = f"/Volumes/{CATALOG}/{SCHEMA}/{VOLUME}"
print("Your landing volume path:", BASE)

# COMMAND ----------

# MAGIC %md
# MAGIC ## Step 3: Upload the files (by hand, in the UI)
# MAGIC Free Edition has restricted outbound internet, so **upload from your laptop**:
# MAGIC 1. Open **Catalog** in the left sidebar → your catalog → `raw` → `landing` volume.
# MAGIC 2. Click **Create directory** twice: `reference` and `transactions`.
# MAGIC 3. Open each folder and click **Upload to this volume**. Upload `users.csv`, `wallets.csv`, `banks.csv`, `failed_payment_reasons.csv` into `reference`, and the 7 `txn_batch_*` files into `transactions`. (Upload only 1 or 2 batches at first, then add the rest later to **test incremental loading**. 😉)

# COMMAND ----------

# MAGIC %md
# MAGIC ## Step 4: Look at what landed

# COMMAND ----------

display(dbutils.fs.ls(f"{BASE}/reference"))

# COMMAND ----------

# Adjust the sub-folder names if you used different ones
display(dbutils.fs.ls(f"{BASE}/transactions"))

# COMMAND ----------

# MAGIC %md
# MAGIC ## Step 5: Peek at one raw file (no cleaning here, that's your job!)
# MAGIC Look closely. Is everything what it claims to be? 🕵️

# COMMAND ----------

peek = (spark.read.option("header", True)
        .csv(f"{BASE}/transactions/*.csv"))
display(peek.limit(20))
print("rows in the CSV batches uploaded so far:", peek.count())

# COMMAND ----------

# MAGIC %md
# MAGIC ## What next? (hints, not answers)
# MAGIC - Read about **Auto Loader** (`cloudFiles`) and **streaming tables** for incremental ingestion.
# MAGIC - One of the batches is **not CSV**. Spot it. 😉
# MAGIC - Create a **Lakeflow pipeline** (sidebar: *Jobs & Pipelines* → *Create* → *ETL pipeline*) and put your bronze/silver/gold in it, with **expectations**.
# MAGIC - Schedule it with **Lakeflow Jobs**.
# MAGIC - Commit your notebooks and pipeline code to **GitHub** from day one: [Git folders](https://docs.databricks.com/aws/en/repos/)
