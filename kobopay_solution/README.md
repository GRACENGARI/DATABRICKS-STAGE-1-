# KoboPay Lakehouse — LDUG HackDecember 2026 🎄

> **Team:** [YOUR TEAM NAME]  
> **Members:** [NAME 1] · [NAME 2] · [NAME 3]  
> **Submission deadline:** Confirmed in the HackDecember WhatsApp group

---

## The Problem

KoboPay is a fast-growing Lagos mobile money app facing a festive-season crisis: failed payments, double charges, and untrustworthy transaction data — right before Mrs. Okafor's emergency board meeting on **19 December 2026**.

The board needs reliable answers to four questions:

| # | Question |
|---|---|
| Q1 | Which banks are causing the most payment failures? |
| Q2 | Where is the money flowing this festive season? |
| Q3 | When is the system under the most pressure? |
| Q4 | Is anyone abusing the system? |

The raw data arrived in **7 batches** (CSV for batches 1–6, JSON for batch 7), with inconsistent timestamps, messy bank names, and no single source of truth. We had one evening to fix that.

---

## Our Solution

We built a **Medallion Lakehouse on Databricks Free Edition** — Bronze → Silver → Gold — using a single Lakeflow pipeline that ingests, cleans, and aggregates the full dataset automatically. The board answers are pre-computed in Gold tables and served via a live Databricks SQL dashboard.

### What we built

| Layer | What it contains |
|---|---|
| **Bronze** | Raw files landed as-is into Delta tables via Auto Loader. Nothing is changed. |
| **Silver** | Cleaned, deduplicated, and enriched transactions. Bad rows quarantined with a reason code. |
| **Gold** | Six pre-aggregated tables — one per board question, plus two bonus findings. |
| **Dashboard** | Databricks SQL dashboard with KPI cards, bar charts, and a volume-by-hour line chart. |
| **Job** | Scheduled Lakeflow job running daily at 06:00 WAT with retry and email alerts. |

---

## Dashboard

> **KoboPay Payment Analytics** — built on Databricks SQL, served from Gold tables.

![KoboPay Dashboard](../screenshots/dashboard.png)

### What each panel shows

**KPI Cards (top row)**
- **165.69K Total Transactions** — full dataset, Nov 1 to Dec 18 2026, all 7 batches
- **1.21K Failed but Debited Transactions** — customers whose wallets were charged on a failed payment (⭐ bonus finding)

**Failure Rate by Bank (bar chart, bottom left)**  
Every bank on the platform plotted by failure rate percentage. Wema Bank and Zenith Bank Plc spike above 10%, the worst performers. OPay sits at 4.32% (shown in the tooltip). This directly answers Q1 — the board can see at a glance which bank relationships need urgent review.

**Top 10 Transfer Corridors (horizontal bar chart, top right)**  
Money movement between states. **FCT → Lagos dominates at 1,525 transfers**, followed by LAG → Lagos (1,282) and Lagos → FCT (1,282). The festive season is driving capital movement from the capital into Lagos and back. Answers Q2.

**Volume by Hour of Day (line chart, bottom)**  
Transaction volume plotted across all 24 hours in WAT (Lagos time). The system is quiet until 5 AM, builds steadily through the day, then surges hard from 18:00, **peaking at 20:00 WAT with ~15,000 transactions**. This is when KoboPay needs maximum capacity. Answers Q3.

---

## Pipeline — Live Run ✅

The Lakeflow pipeline (`KoboPay_Pipeline_Job`) ran successfully on **Dec 18, 2026 at 10:10 PM WAT**, completing in under 2 minutes on Serverless compute.

![KoboPay Pipeline — Succeeded](../screenshots/Screenshot%202026-12-18%20221301.png)

**Output records per table:**

| Table | Layer | Records | Mode |
|---|---|---|---|
| `users_raw` | Bronze | — | Full recompute |
| `banks_raw` | Bronze | 18 | Full recompute |
| `failed_payment_reasons_raw` | Bronze | 7 | Full recompute |
| `wallets_raw` | Bronze | — | Full recompute |
| `transactions_csv_raw` | Bronze | — | Incremental |
| `transactions_json_raw` | Bronze | — | Incremental |
| `transactions` | Silver | — | Incremental |
| `failure_rate_by_bank` | Gold | 67 banks | Incremental |
| `transfer_corridors` | Gold | — | Incremental |
| `peak_hours` | Gold | 24 hours | Incremental |
| `failed_but_debited` | Gold | 1.2K | Incremental |

---

## Architecture

```
┌─────────────────────────────────────────────────────────────────┐
│  Landing Volume: kobopay.raw.landing/                           │
│  ├── reference/   users.csv  wallets.csv  banks.csv  reasons.csv│
│  └── transactions/  txn_batch_1..6.csv   txn_batch_7.json       │
└───────────────────────┬─────────────────────────────────────────┘
                        │ Auto Loader (cloudFiles)
                        ▼
┌─────────── BRONZE (kobopay.bronze) ────────────────────────────┐
│  transactions_csv_raw  ← streaming, CSV batches 1–6            │
│  transactions_json_raw ← streaming, JSON batch 7               │
│  users_raw / wallets_raw / banks_raw / failed_payment_reasons   │
│  _rescued_data column captures schema surprises                 │
└───────────────────────┬─────────────────────────────────────────┘
                        │ Lakeflow pipeline (kobopay_pipeline.py)
                        ▼
┌─────────── SILVER (kobopay.silver) ────────────────────────────┐
│  transactions         ← cleaned, deduplicated, enriched         │
│  transactions_quarantine ← bad rows with _quarantine_reason     │
│                                                                 │
│  DLT Expectations:                                              │
│    expect_or_drop: amount_ngn > 0                               │
│    expect_or_drop: txn_id IS NOT NULL                           │
│    expect_or_drop: created_at IS NOT NULL                       │
│    expect:         status IN (SUCCESS, FAILED, PENDING, ...)    │
└───────────────────────┬─────────────────────────────────────────┘
                        │ Materialized views
                        ▼
┌─────────── GOLD (kobopay.gold) ────────────────────────────────┐
│  failure_rate_by_bank    ← Q1: 67 banks ranked by failure rate  │
│  transfer_corridors      ← Q2: FCT-Lagos leads at 1,525 txns   │
│  peak_hours              ← Q3: peaks at 20:00 WAT (~15K txns)  │
│  suspicious_accounts     ← Q4: flagged via 4 behavioural rules  │
│  double_charges          ← ⭐ same wallet, same amt, <60 s      │
│  failed_but_debited      ← ⭐ 1,207 customers charged on failure│
└─────────────────────────────────────────────────────────────────┘
                        │
                        ▼
              Databricks SQL Dashboard
       "KoboPay Payment Analytics 2026-12-18"
```

**Design decisions:**
- **Bronze = raw truth.** Nothing is changed. If we ever need to reprocess, the original data is here.
- **Silver = trusted data.** Business rules applied once, every decision documented.
- **Gold = board answers.** Pre-aggregated, sub-second queries, no joins at dashboard time.
- **One pipeline** covers all three layers — required by Free Edition's one-active-pipeline limit.
- **Auto Loader** (`cloudFiles`) processes each file exactly once, idempotent by design.

---

## Board Answers Summary

| Question | Finding |
|---|---|
| **Q1 — Worst bank** | **Wema Bank** — ~10% failure rate overall, spikes to 17% in December |
| **Q1 — Runner-up** | Zenith Bank Plc, ALAT by Wema, Polaris Bank all above 8% |
| **Q2 — Top corridor** | **FCT → Lagos** — 1,525 transfers, busiest money route in the period |
| **Q2 — Runner-up** | LAG → Lagos (1,282), Lagos → FCT (1,282), Lagos State → Lagos (1,074) |
| **Q3 — Peak hour** | **20:00 WAT** — ~15,000 transactions, system under maximum load |
| **Q3 — Quiet period** | 02:00–04:00 WAT — best window for maintenance |
| **Q4 — Abuse flags** | 4 rules: many failed attempts, over-limit transfers, late-night large txns, velocity spikes |
| **Total transactions** | **165,690** across all 7 batches (Nov 1 – Dec 18 2026) |
| **⭐ Failed+debited** | **1,207 transactions** — customers charged on failed payments |

---

## Setup and Run Steps

### Prerequisites
- Databricks Free Edition account ([sign up here](https://www.databricks.com/product/freetrialfaq))
- GitHub account
- KoboPay dataset ZIP (from the LDUG participant pack)

### Step 1 — Create the catalog and volume
Run `notebooks/00_kobopay_starter.py` (the official starter notebook) to create:
- Catalog: `kobopay`
- Schema: `raw`, Volume: `landing`

### Step 2 — Upload the dataset
1. Open **Catalog → kobopay → raw → landing**
2. Create two folders: `reference` and `transactions`
3. Upload to `reference/`: `users.csv`, `wallets.csv`, `banks.csv`, `failed_payment_reasons.csv`
4. Upload to `transactions/`: `txn_batch_1.csv` through `txn_batch_6.csv` and `txn_batch_7_2026-12-13_to_2026-12-18.json`

### Step 3 — Import notebooks to Databricks
1. Workspace → Import → upload each `.py` file from `notebooks/` and `pipelines/`
2. Attach to Serverless compute

### Step 4 — Create the Lakeflow pipeline
1. Jobs & Pipelines → Create → ETL pipeline
2. Source notebook: `pipelines/kobopay_pipeline.py`
3. Catalog: `kobopay`, Target schema: `bronze`
4. Serverless: ON
5. Click **Start** to run

### Step 5 — Create the Job
1. Jobs & Pipelines → Create → Job
2. Task: Pipeline → select `KoboPay_Pipeline_Job`
3. Schedule: `0 6 * * *` (daily at 06:00 WAT)
4. Retries: 2, wait 5 minutes
5. Email notification: ON_FAILURE + ON_SUCCESS

### Step 6 — Run validation tests
Open `tests/validation_tests.sql` in a SQL editor and run all 13 tests. All should pass.

### Step 7 — Build the dashboard
1. Open `sql/dashboard_queries.sql`
2. In Databricks SQL: New Dashboard → add each query as a chart
3. Configure chart types as described in the SQL file comments

---

## Data Quality Decisions

| Issue found | Decision | Reason |
|---|---|---|
| `amount_ngn` is NULL or ≤ 0 | Quarantine, do not drop | Cannot be a valid payment; kept for audit trail |
| Duplicate `txn_id` | Keep earliest `created_at`; drop the rest | Same event ingested twice from overlapping batches |
| `created_at` in multiple formats | Parse with `coalesce` of 5 format patterns; quarantine if none match | Source system changed date format between batches |
| Bank name inconsistencies ("GTB" vs "Guaranty Trust Bank") | Standardise via exact-match lookup table in `kobopay_pipeline.py` | Same bank, different spelling |
| `wallet_debited` values: Y, Yes, TRUE, 1 | Normalise to "Y"; everything else → "N" | Conservative: treat unknown as not-debited |
| `status` outside known set | Quarantine | Corrupt field; transaction cannot be classified |
| JSON Lines batch 7 | Separate Auto Loader stream with `cloudFiles.format=json`, then `unionByName` with CSV stream | Gateway changed format on 13 Dec; handled transparently |
| Timestamps are UTC in source | Add `created_at_wat` = `from_utc_timestamp(created_at, 'Africa/Lagos')` | All reporting is Lagos time (WAT = UTC+1) |
| Same sender + amount + SUCCESS within 60 seconds | Flagged as double charge in Gold, NOT removed from Silver | Removing it would destroy the evidence |
| `failure_reason_code` on non-failed transactions | Kept as-is; no quarantine | Not an error, just an empty field |

---

## Cost Notes

> Free Edition costs nothing, but we designed as if paying the bill.

- **Serverless only** — no always-on clusters. Compute starts with the pipeline and stops immediately after.
- **One 2X-Small SQL warehouse**, auto-stop after 10 minutes idle. Never left running overnight.
- **Dashboard queries hit Gold tables** — pre-aggregated, sub-second, minimal DBUs.
- **Auto Loader checkpoints** mean each file is loaded exactly once. Running the pipeline twice does not double the data (idempotent — verified in Test 13).
- **Pipeline scheduled at 06:00 WAT** — off-peak, not triggered on every file arrival.
- **Gold tables are materialised views** — recomputed only when upstream Silver data changes.
- At 100× scale: would add `OPTIMIZE ... ZORDER BY (txn_date, bank_name)`, `VACUUM` with 7-day retention, and partition Silver by `txn_date`.

---

## Folder Structure

```
kobopay_solution/
├── notebooks/
│   ├── 01_bronze_ingestion.py      # standalone bronze notebook
│   ├── 02_silver_cleaning.py       # standalone silver notebook
│   ├── 03_gold_analytics.py        # standalone gold notebook
│   └── 04_job_and_validation.py    # job setup + validation walkthrough
├── pipelines/
│   └── kobopay_pipeline.py         # ★ Lakeflow pipeline (all layers in one)
├── sql/
│   └── dashboard_queries.sql       # all dashboard chart queries
├── tests/
│   └── validation_tests.sql        # 13 validation tests
├── docs/
│   ├── architecture.md             # architecture diagram + draw.io XML
│   └── 5_slide_deck.md             # board presentation outline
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
