# 4-Day Execution Plan — KoboPay HackDecember 2026

## Day 1 (TODAY — Dec 14) — Foundation
**Goal: pipeline runs end-to-end on batch 1 only**

- [ ] Create GitHub repo, make first commit (even just the README skeleton)
- [ ] Sign up / log into Databricks Free Edition
- [ ] Create catalog `kobopay`, schema `raw`, volume `landing`
- [ ] Upload ONLY `users.csv`, `wallets.csv`, `banks.csv`, `failed_payment_reasons.csv`
      + `txn_batch_1.csv` to the volume
- [ ] Import `pipelines/kobopay_pipeline.py` into Databricks Workspace
- [ ] Create Lakeflow pipeline from that notebook, run it
- [ ] Verify: bronze tables exist, silver.transactions has rows
- [ ] Commit: "Day 1: pipeline running on batch 1, bronze and silver working"

## Day 2 (Dec 15) — Full Data + Gold
**Goal: all 7 batches loaded, all gold tables populated**

- [ ] Upload `txn_batch_2.csv` through `txn_batch_6.csv`
- [ ] Run pipeline — verify only NEW batches loaded (Auto Loader checkpoint working)
- [ ] Upload `txn_batch_7_2026-12-13_to_2026-12-18.json`
- [ ] Run pipeline again — verify batch 7 (JSON) also loads
- [ ] Check all gold tables: failure_rate_by_bank, transfer_corridors, peak_hours, suspicious_accounts, double_charges, failed_but_debited
- [ ] Run `tests/validation_tests.sql` — fix any failures
- [ ] Commit: "Day 2: all 7 batches ingested including JSON Lines, gold tables complete"

## Day 3 (Dec 16) — Dashboard + Job + Polish
**Goal: dashboard built, job scheduled, README filled in**

- [ ] In Databricks SQL: create dashboard using `sql/dashboard_queries.sql`
       - Chart 1: failure rate by bank (bar chart)
       - Chart 2: top corridors (horizontal bar)
       - Chart 3: peak hours (line chart)
       - Chart 4: KPI tiles for suspicious + bonus metrics
- [ ] Create Lakeflow Job (see `notebooks/04_job_and_validation.py` Part A)
      - Schedule: daily 06:00 WAT
      - 2 retries, email alerts
- [ ] Screenshot the job run and dashboard
- [ ] Fill in real numbers in README "Results" table
- [ ] Run validation tests one more time
- [ ] Commit: "Day 3: dashboard built, job configured, README results filled in"

## Day 4 (Dec 17) — Presentation + Submit
**Goal: submitted with 5 slides, screenshots, everything checked**

- [ ] Fill in `docs/5_slide_deck.md` with real numbers
- [ ] Create the actual slide deck (Google Slides / PowerPoint / Canva)
       - Use charts from the dashboard as screenshots on slide 3
- [ ] Export slide deck as PDF
- [ ] Add architecture diagram to `docs/` and README
- [ ] Final commit: "Day 4: submission ready — slides, diagram, all tests passing"
- [ ] Fill in submission form:
       - Team name + members
       - GitHub repo link (make public!)
       - Slide deck link
       - Dashboard screenshots
       - Pipeline run + job screenshots
- [ ] Practise 2-minute presentation OUT LOUD

## Scoring reminder (what judges check)
| Points | What to verify before submitting |
|---|---|
| 20 Reliability | Tests pass, idempotency confirmed, retries set |
| 15 Architecture | Diagram in README, rationale written |
| 15 Data Quality | Quarantine table has rows, decisions documented in README |
| 10 Unity Catalog | Table comments set, schemas named correctly |
| 10 Cost | "Cost Notes" section in README |
| 15 GitHub | Commits every day, meaningful messages, clean structure |
| 15 Presentation | 5 slides, real numbers, 2-min rehearsed |
