# KoboPay Lakehouse — LDUG HackDecember 2026 🎄

> **Team:** [YOUR TEAM NAME]  
> **Members:** [NAME 1] · [NAME 2] · [NAME 3]  
> **Submission deadline:** Confirmed in the HackDecember WhatsApp group

---

## The Problem

KoboPay, a fast-growing Lagos mobile money app, is experiencing a festive-season crisis: failed payments, double charges, and untrustworthy data — right before Mrs. Okafor's emergency board meeting on 19 December 2026. The board needs reliable answers to four questions:

1. Which banks are causing the most payment failures?
2. Where is the money flowing this festive season?
3. When is the system under the most pressure?
4. Is anyone abusing the system?

We built a reliable, cost-aware lakehouse on Databricks Free Edition to answer these questions and surface two bonus findings: double charges and failed-but-debited transactions.

---

## Architecture

```
┌─────────────────────────────────────────────────────────────────┐
│  Landing Volume: kobopay.raw.landing/                           │
│  ├── reference/   users.csv  wallets.csv  banks.csv  reasons.csv│
│  └── transactions/  txn_batch_1..6.csv   txn_batch_7.jsonl      │
└───────────────────────┬─────────────────────────────────────────┘
                        │ Auto Loader (cloudFiles)
                        ▼
┌─────────── BRONZE (kobopay.bronze) ────────────────────────────┐
│  transactions_raw     ← streaming table, raw CSV + JSON merged  │
│  users_raw / wallets_raw / banks_raw / failed_payment_reasons   │
│  _rescued_data column captures schema surprises                 │
└───────────────────────┬─────────────────────────────────────────┘
                        │ Lakeflow pipeline
                        ▼
┌─────────── SILVER (kobopay.silver) ────────────────────────────┐
│  transactions         ← cleaned, deduplicated, enriched         │
│  transactions_quarantine ← bad rows with _quarantine_reason     │
│                                                                 │
│  Expectations (DLT):                                           │
│    expect_or_drop: amount_ngn > 0                              │
│    expect_or_drop: txn_id IS NOT NULL                          │
│    expect_or_drop: created_at IS NOT NULL                      │
│    expect:         status IN (SUCCESS, FAILED, PENDING, ...)    │
└───────────────────────┬─────────────────────────────────────────┘
                        │ Materialized views
                        ▼
┌─────────── GOLD (kobopay.gold) ────────────────────────────────┐
│  failure_rate_by_bank    ← Q1: worst banks                      │
│  transfer_corridors      ← Q2: Lagos → Enugu etc.               │
│  peak_hours              ← Q3: busiest hours in WAT             │
│  suspicious_accounts     ← Q4: abusive accounts (4 rules)       │
│  double_charges          ← ⭐ same wallet, same amt, <60s        │
│  failed_but_debited      ← ⭐ wallet debited on failed txn       │
└─────────────────────────────────────────────────────────────────┘
                        │
                        ▼
              Databricks Dashboard
```

**Why this design:**
- **Bronze = raw truth.** Nothing is changed. If we ever need to reprocess, the original data is here.
- **Silver = trusted data.** Business rules are applied once, consistently, and every decision is documented.
- **Gold = board answers.** Cheap to query, pre-aggregated, no joins at dashboard time.
- **One Lakeflow pipeline** covers all three layers, which is required by Free Edition's one-active-pipeline limit.
- **Auto Loader** (`cloudFiles`) means each file is processed exactly once — idempotent by design.

---

## Results (Board Answers)

> Fill in these numbers after running the pipeline on the full dataset.

| Question | Finding |
|---|---|
| **Q1 Worst bank** | **Wema** — 10.16% failure rate overall, 17.05% in December |
| **Q1 Runner-up** | Wema Rank (9.78%), ALAT by Wema (9.57%), Polaris (8.76%) |
| **Q2 Top corridor** | **FCT → Lagos** — 1,525 transfers (639 in December) |
| **Q2 Runner-up** | Lagos → FCT (1,282), Lagos State → Lagos (1,074) |
| **Q3 Peak hour (WAT)** | **20:00 WAT (8 PM)** — 15,356 transactions |
| **Q3 Runner-up** | 19:00 WAT (14,583 txns), 21:00 WAT (13,519 txns) |
| **Total transactions** | **165,686** across 6 CSV batches (Nov 1 – Dec 12) |
| **⭐ Failed+debited** | **1,207 transactions** — customers charged on failed txns |

---

## Setup and Run Steps

Anyone should be able to reproduce this from scratch.

### Prerequisites
- Databricks Free Edition account ([sign up here](https://www.databricks.com/product/freetrialfaq))
- GitHub account
- KoboPay dataset ZIP (from the LDUG participant pack)

### Step 1: Create the catalog and volume
Run `notebooks/00_kobopay_starter.py` (the official starter notebook) to create:
- Catalog: `kobopay`
- Schema: `raw`, Volume: `landing`

### Step 2: Upload the dataset
1. Open **Catalog → kobopay → raw → landing**
2. Create two folders: `reference` and `transactions`
3. Upload to `reference/`: `users.csv`, `wallets.csv`, `banks.csv`, `failed_payment_reasons.csv`
4. Upload to `transactions/`: `txn_batch_1.csv` through `txn_batch_6.csv` and `txn_batch_7_2026-12-13_to_2026-12-18.json`

### Step 3: Import notebooks to Databricks
1. Workspace → Import → upload each `.py` file from `notebooks/` and `pipelines/`
2. Attach to Serverless compute

### Step 4: Create the Lakeflow pipeline
1. Jobs & Pipelines → Create → ETL pipeline
2. Source notebook: `pipelines/kobopay_pipeline.py`
3. Catalog: `kobopay`, Target schema: `bronze`
4. Serverless: ON
5. Click **Start** to run

### Step 5: Create the Job
1. Jobs & Pipelines → Create → Job
2. Task: Pipeline → select `KoboPay Pipeline Job`
3. Schedule: `0 6 * * *` (daily at 06:00 WAT)
4. Retries: 2, wait 5 minutes
5. Email notification: ON_FAILURE + ON_SUCCESS

### Step 6: Run validation tests
Open `tests/validation_tests.sql` in a SQL editor and run all 13 tests. All should pass.

### Step 7: Build the dashboard
1. Open `sql/dashboard_queries.sql`
2. In Databricks SQL: New Dashboard → add each query as a chart
3. Configure chart types as described in the SQL comments

---

## Data Quality Decisions

Every decision we made when cleaning the data is recorded here.

| Issue found | Decision | Reason |
|---|---|---|
| `amount_ngn` is NULL or ≤ 0 | Quarantine (do not drop) | Cannot be a valid payment; kept for audit |
| Duplicate `txn_id` | Keep the row with the earliest `created_at`; drop the rest | Same event ingested twice from overlapping batches |
| `created_at` in multiple formats | Parse with `coalesce` of 6 format patterns; quarantine if none match | Source system changed date format between batches |
| Bank name inconsistencies ("GTB" vs "Guaranty Trust Bank") | Standardise via exact-match lookup table (documented in `02_silver_cleaning.py`) | Same bank, different spelling |
| `wallet_debited` values: Y, Yes, TRUE, 1 | Normalise to "Y"; everything else → "N" | Conservative: treat unknown as not-debited |
| `status` outside known set | Quarantine | Corrupt field; cannot classify transaction |
| JSON Lines batch 7 | Loaded via separate Auto Loader stream with `cloudFiles.format=json`, then `unionByName` with CSV stream | Gateway changed format on 13 Dec; handled transparently |
| Timestamps are UTC in source | Add `created_at_wat` column = `from_utc_timestamp(created_at, 'Africa/Lagos')` | All KoboPay reporting is Lagos time (WAT = UTC+1) |
| Same sender + amount + SUCCESS within 60 seconds | Flagged as double charge in gold, NOT removed from silver | Removal would destroy the evidence |
| `failure_reason_code` on non-failed transactions | Kept as-is (may be NULL); no quarantine | Not an error, just an empty field |

---

## Cost Notes

> Free Edition costs nothing, but we designed as if paying the bill.

**Compute choices**
- Serverless only — no always-on clusters. Compute starts when the pipeline runs and stops immediately after.
- One SQL warehouse (2X-Small, auto-stop after 10 minutes idle). Never left running.
- Dashboard queries hit pre-aggregated gold tables — sub-second, minimal DBUs.

**Incremental processing**
- Auto Loader tracks a checkpoint per stream. Each file is loaded exactly once.
- Running the pipeline twice does not double the data (idempotent — verified in `tests/validation_tests.sql` Test 13).
- Reference tables are small (~5,000 rows) so full reload on each run costs negligible compute.

**Avoiding wasted recomputation**
- Pipeline is scheduled once daily at 06:00 WAT (off-peak). Not triggered on every file arrival.
- Gold tables are materialised views — recomputed only when upstream data changes.
- Development was done on a sample (batch 1 only) before running the full pipeline.

**Table optimisation**
- `delta.autoOptimize.optimizeWrite = true` on the silver table — Databricks auto-compacts small files on write.
- At 100× the data: would add `OPTIMIZE ... ZORDER BY (txn_date, bank_name)` for partition pruning on the most common filter columns, and `VACUUM` with a 7-day retention.
- Partitioning by `txn_date` would become worthwhile at 100× scale.

---

## Folder Structure

```
kobopay_solution/
├── notebooks/
│   ├── 01_bronze_ingestion.py      # standalone bronze notebook
│   ├── 02_silver_cleaning.py       # standalone silver notebook
│   ├── 03_gold_analytics.py        # standalone gold notebook
│   └── 04_job_and_validation.py    # job setup instructions + validation
├── pipelines/
│   └── kobopay_pipeline.py         # ★ Lakeflow pipeline (all layers in one)
├── sql/
│   └── dashboard_queries.sql       # dashboard chart queries
├── tests/
│   └── validation_tests.sql        # 13 validation tests
├── docs/
│   └── architecture.md             # architecture diagram description
└── README.md                       # this file
```

---

## Team Members

| Name | GitHub | Contributions |
|---|---|---|
| [NAME 1] | [@handle] | Pipeline, bronze, silver |
| [NAME 2] | [@handle] | Gold analytics, dashboard |
| [NAME 3] | [@handle] | README, validation, presentation |

---

*Good luck to all teams. Save Christmas! 🎄*
