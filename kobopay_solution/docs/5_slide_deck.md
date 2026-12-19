# KoboPay — 5-Slide Presentation Deck
## LDUG HackDecember 2026

> **2 minutes total = ~25 seconds per slide. Practise out loud.**
> Export as PDF before submission.

---

## SLIDE 1 — The Problem
**Title:** Save Christmas at KoboPay

**The problem in one sentence:**
*KoboPay's December payment failures are costing customers money and trust — the board needs reliable answers now.*

**Key numbers to show (big, bold):**
- **165,690 transactions** across 7 batches | Nov 1 – Dec 18, 2026
- **1,207 customers** charged on failed transactions
- Complaints: "My transfer failed but I was debited!" / "Why charged twice?!"

**Visual suggestion:** Four bold question cards:
- ❓ Which banks fail the most?
- ❓ Where is money flowing?
- ❓ When is the system overwhelmed?
- ❓ Is anyone abusing the system?

**What to say (25 sec):**
> "KoboPay is a Lagos mobile money app. December hit, payments started failing, customers are angry, and Mrs. Okafor has a board meeting tomorrow. Our job: build a reliable data pipeline overnight and give the board answers they can trust."

---

## SLIDE 2 — Architecture
**Title:** Medallion Lakehouse on Databricks Free Edition

**Content:** Paste architecture diagram here (from `docs/architecture.md` or draw.io export).

```
Landing Volume → Auto Loader → BRONZE → Lakeflow Pipeline → SILVER → GOLD → Dashboard
```

**One-sentence rationale:**
> *Bronze keeps raw truth, silver applies quality rules once and consistently, gold pre-aggregates answers for sub-second dashboard queries — all driven by one Auto Loader → Lakeflow pipeline that runs daily and never double-counts data.*

**Key design callouts:**
- ✅ Auto Loader — incremental, idempotent, handles both CSV (batches 1–6) and JSON Lines (batch 7)
- ✅ DLT Expectations — bad rows quarantined with a reason code, never silently dropped
- ✅ One pipeline, one job, scheduled daily at 06:00 WAT (off-peak, low cost)
- ✅ Unity Catalog: `kobopay.bronze / silver / gold` — full lineage, table comments
- ✅ Pipeline ran in **under 2 minutes** on Serverless compute — Dec 18, 10:10 PM WAT ✅

**What to say (25 sec):**
> "Three layers: bronze is raw data, unchanged. Silver cleans, deduplicates, and standardises — every decision is in code. Gold is pre-aggregated answers. Auto Loader means each file loads exactly once. The whole thing runs in one Lakeflow pipeline, completed in under two minutes."

---

## SLIDE 3 — Insights for the Board
**Title:** What the data says

**Chart 1 (top-left): Q1 — Failure Rate by Bank**
- Bar chart: bank names on X, failure rate % on Y
- Callout: **Wema Bank fails ~10% of transactions — rises to 17% in December**
- Runner-up: Zenith Bank Plc, ALAT by Wema, Polaris Bank all above 8%

**Chart 2 (top-right): Q2 — Top Transfer Corridors**
- Horizontal bar: top 10 corridors
- Callout: **FCT → Lagos is the busiest route — 1,525 total transfers, 639 in December alone**
- Runner-up: LAG → Lagos (1,282), Lagos → FCT (1,282), Lagos State → Lagos (1,074)

**Chart 3 (bottom): Q3 — Peak Hours (WAT)**
- Line chart: hour 0–23 on X, transaction count on Y
- Callout: **System peaks at 20:00 WAT — ~15,000 transactions in a single hour**
- Quiet window: 02:00–04:00 WAT — best time for maintenance

**Bonus KPIs:**
- 🚨 Suspicious accounts flagged across 4 behavioural rules
- ❗ **1,207 failed-but-debited transactions** — customers lost real money

**What to say (25 sec):**
> "Wema Bank has the worst failure rate at 10%, rising to 17% in December. FCT to Lagos is the busiest money corridor with 1,525 transfers. Transactions peak at 8 PM — that's when the system needs maximum capacity. And 1,207 customers were debited on transactions that failed."

---

## SLIDE 4 — Reliability and Cost
**Title:** Trustworthy and cheap by design

**Reliability:**
| What we did | Why it matters |
|---|---|
| Auto Loader + checkpoints | Each file processed exactly once |
| DLT Expectations (4 rules) | Bad rows captured, never silently dropped |
| Deduplication by `txn_id` | No double-counting in reports |
| Quarantine table | Full audit trail of all rejected data |
| Lakeflow Job: 2 retries + email alerts | Pipeline recovers automatically |
| 13 validation tests | Numbers verified after every run |

**Cost:**
| Decision | Saving |
|---|---|
| Serverless only | No idle cluster cost |
| Incremental loading | Only new files processed each run |
| Daily schedule at 06:00 WAT | Off-peak, avoids quota burn |
| Gold = pre-aggregated tables | Dashboards cost near-zero compute |
| Auto-stop SQL warehouse | Stops after 10 min idle |

**What to say (25 sec):**
> "Every data fix is documented in code. Bad rows go to a quarantine table — nothing is silently dropped. Running the pipeline twice gives the same result — idempotent by design. On cost: serverless plus incremental means we only compute what's new, and dashboards hit pre-aggregated gold tables."

---

## SLIDE 5 — Recommendations to Mrs. Okafor
**Title:** What the board should do now

**Immediate actions (this week):**
1. 🔴 **Audit Wema Bank integration** — 10% failure rate overall, 17% in December, unacceptable
2. 🔴 **Reconcile 1,207 failed-but-debited transactions** — customers owed refunds now
3. 🔴 **Investigate double-charge pairs** — same wallet, same amount, charged twice within 60 seconds
4. 🟡 **Review flagged suspicious accounts** with the Risk team

**With more time (next sprint):**
- Real-time streaming pipeline (micro-batch, 5-min SLA) for live failure alerts
- Automated refund workflow triggered directly by the `failed_but_debited` table
- ML anomaly detection on `suspicious_accounts` to replace rule-based flagging
- Bank SLA dashboard shared with partner banks so they can self-serve their own metrics
- Unity Catalog row-level security so Risk team only sees flagged accounts

**Closing line:**
> *"The data is now trustworthy. The board can act on these numbers with confidence."*

**What to say (25 sec):**
> "Three things need immediate action: audit Wema Bank, reconcile the 1,207 failed-but-debited customers, and investigate double charges. With more time we'd move to real-time streaming and automated refunds. The pipeline is live, the data is clean, and the board can trust these numbers."

---

## Submission checklist
- [ ] All five slides fit in 2 minutes when practised aloud
- [ ] Charts on slide 3 (not tables)
- [ ] Architecture diagram pasted on slide 2
- [ ] Exported as PDF
- [ ] Link added to submission form
