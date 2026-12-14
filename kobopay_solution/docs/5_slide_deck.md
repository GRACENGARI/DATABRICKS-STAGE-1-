# KoboPay — 5-Slide Presentation Deck
## LDUG HackDecember 2026

> **2 minutes total = ~25 seconds per slide. Practise out loud.**
> Use Google Slides, PowerPoint, or Canva. Export as PDF before submission.

---

## SLIDE 1 — The Problem
**Title:** Save Christmas at KoboPay 🎄

**Content:**
- **Who we are:** [Team Name] — [Member 1], [Member 2], [Member 3]
- **The problem in one sentence:**  
  *KoboPay's December payment failures are costing customers money and trust — the board needs reliable answers in 24 hours.*

**Key numbers to show (big, bold):**
- ~218,000 transactions | 7 weeks of data | ₦100,000 prize 😄
- Complaints: "My transfer failed but I was debited!" / "Why charged twice?!"

**Visual suggestion:** KoboPay logo mockup on left, four board question icons on right.

**What to say (25 sec):**
> "We're [Team Name]. KoboPay is a Lagos mobile money app. December hit, payments started failing, customers are angry, and Mrs. Okafor has a board meeting in four days. Our job: build a reliable data pipeline and give the board answers they can trust."

---

## SLIDE 2 — Architecture
**Title:** Medallion Lakehouse on Databricks Free Edition

**Content:** Paste your architecture diagram here (from `docs/architecture.md` or draw.io export).

**One-sentence rationale (put it below the diagram):**
> *Bronze keeps raw truth, silver applies quality rules once and consistently, gold pre-aggregates answers for sub-second dashboard queries — all driven by one Auto Loader → Lakeflow pipeline that runs daily and never double-counts data.*

**Key design callouts (bullets):**
- ✅ Auto Loader → incremental, idempotent, handles CSV + JSON Lines
- ✅ DLT Expectations → bad rows quarantined, not silently dropped
- ✅ One pipeline, one job, daily at 06:00 WAT (off-peak, low cost)
- ✅ Unity Catalog: `kobopay.bronze / silver / gold` with table comments

**What to say (25 sec):**
> "Three layers: bronze is raw data, unchanged. Silver cleans, deduplicates, and standardises — every decision is documented. Gold is pre-aggregated answers. Auto Loader means each file loads exactly once. The whole thing runs in one Lakeflow pipeline, scheduled daily."

---

## SLIDE 3 — Insights for the Board
**Title:** What the data says 📊

**Use charts, not tables. Fill in real numbers after running the pipeline.**

**Chart 1 (top-left): Q1 — Failure Rate by Bank**
- Bar chart: bank names on X, failure rate % on Y
- Callout: "**[WORST BANK]** fails [X]% of transactions — [Y]% worse in December"

**Chart 2 (top-right): Q2 — Top Transfer Corridors**
- Horizontal bar: top 10 corridors
- Callout: "**Lagos → Enugu** is the busiest route — [N] transfers in December alone"

**Chart 3 (bottom-left): Q3 — Peak Hours (WAT)**
- Line chart: hour 0–23 on X, transaction count on Y
- Callout: "**Peak: [H]:00 WAT** — [N] transactions per hour"

**Chart 4 (bottom-right): Q4 + Bonuses**
- KPI tiles:
  - 🚨 [N] suspicious accounts flagged
  - 💸 ₦[X]M in double charges ([N] customer pairs)
  - ❗ ₦[X]M lost on failed-but-debited transactions

**What to say (25 sec):**
> "[BANK] has the worst failure rate at [X]%, and it's getting worse in December. The Lagos to Enugu corridor carries the most money. Transactions peak at [H] in the evening. We found [N] double charges totalling ₦[X] million — and ₦[X] million more left wallets on transactions that failed."

---

## SLIDE 4 — Reliability and Cost
**Title:** Trustworthy and cheap by design 🛡️💸

**Reliability column:**
| What we did | Why it matters |
|---|---|
| Auto Loader + checkpoints | Each file processed exactly once |
| DLT Expectations (4 rules) | Bad rows captured, never silently dropped |
| Deduplication by `txn_id` | No double-counting in reports |
| Quarantine table | Audit trail of all rejected data |
| Lakeflow Job: 2 retries + email alerts | Pipeline recovers automatically |
| 13 validation tests | Numbers verified after every run |

**Cost column:**
| Decision | Saving |
|---|---|
| Serverless only | No idle cluster cost |
| Incremental (not full reload) | Only new files processed each run |
| Daily schedule at 06:00 WAT | Off-peak, avoids quota burn |
| Gold = pre-aggregated | Dashboards cost near-zero compute |
| Auto-stop SQL warehouse | Stops after 10 min idle |

**What to say (25 sec):**
> "Every fix we made to the data is documented and visible in code. Bad rows go to a quarantine table — we never silently drop data. The pipeline is idempotent: running it twice gives the same result. On cost: serverless plus incremental means we only compute what's new, and dashboards hit pre-aggregated gold tables."

---

## SLIDE 5 — What Next?
**Title:** Recommendations to Mrs. Okafor

**Immediate actions (this week):**
1. 🔴 Suspend or audit **[WORST BANK]** integration — [X]% failure rate is unacceptable
2. 🔴 Investigate and refund **[N] double-charge customers** — ₦[X]M exposure
3. 🔴 Reconcile **₦[X]M in failed-but-debited** transactions urgently
4. 🟡 Review **[N] suspicious accounts** with the Risk team

**With more time (next sprint):**
- Real-time streaming pipeline (micro-batch, 5-minute SLA) for live failure alerts
- Automated refund workflow triggered by `failed_but_debited` table
- ML anomaly detection model on `suspicious_accounts` to replace rule-based flagging
- Bank SLA dashboard shared with partner banks so they can self-serve their own metrics
- Unity Catalog row-level security so the Risk team only sees flagged accounts

**Closing line:**
> *"The data is now trustworthy. The board can act on these numbers with confidence."*

**What to say (25 sec):**
> "Three things need immediate action: audit [worst bank], refund double-charge customers, and reconcile failed-but-debited money. With more time, we'd move to real-time streaming and automated refunds. The pipeline is live, the data is clean, and the board can trust these numbers."

---

## Submission checklist
- [ ] All five slides fit in 2 minutes when practised aloud
- [ ] Real numbers filled in (not placeholders)
- [ ] Charts, not tables, on slide 3
- [ ] Exported as PDF
- [ ] Link added to submission form
