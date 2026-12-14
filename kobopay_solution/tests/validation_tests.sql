-- =============================================================
-- KoboPay Validation Tests
-- Run these in a Databricks SQL editor or notebook after each pipeline run.
-- All queries should return 0 rows (or the noted exception).
-- =============================================================

-- TEST 1: No duplicate txn_id in silver
-- Expected: 0 rows
SELECT txn_id, COUNT(*) AS cnt
FROM kobopay.silver.transactions
GROUP BY txn_id
HAVING cnt > 1;


-- TEST 2: No NULL or non-positive amounts in silver
-- Expected: 0 rows
SELECT COUNT(*) AS bad_amount_count
FROM kobopay.silver.transactions
WHERE amount_ngn IS NULL OR amount_ngn <= 0
HAVING bad_amount_count > 0;


-- TEST 3: No invalid status values in silver
-- Expected: 0 rows
SELECT DISTINCT status
FROM kobopay.silver.transactions
WHERE status NOT IN ('SUCCESS', 'FAILED', 'PENDING', 'REVERSED');


-- TEST 4: All transactions within Nov 1 – Dec 18 2026
-- Expected: 0 rows
SELECT COUNT(*) AS out_of_range
FROM kobopay.silver.transactions
WHERE txn_date < '2026-11-01' OR txn_date > '2026-12-18'
HAVING out_of_range > 0;


-- TEST 5: wallet_debited only 'Y' or 'N'
-- Expected: 0 rows
SELECT DISTINCT wallet_debited
FROM kobopay.silver.transactions
WHERE wallet_debited NOT IN ('Y', 'N');


-- TEST 6: All 7 batches are present in bronze
-- Expected: 7 rows, one per batch
SELECT _batch, COUNT(*) AS rows, _file_format
FROM kobopay.bronze.transactions_raw
GROUP BY _batch, _file_format
ORDER BY _batch;
-- Confirm batch 7 has _file_format = 'json'


-- TEST 7: Quarantine table is not empty (data quality is catching bad rows)
-- Expected: > 0
SELECT COUNT(*) AS quarantined_rows FROM kobopay.silver.transactions_quarantine;


-- TEST 8: Silver has fewer rows than bronze (quarantine is working)
-- Expected: silver_rows < bronze_rows
SELECT
    b.bronze_rows,
    s.silver_rows,
    b.bronze_rows - s.silver_rows AS quarantined,
    ROUND((b.bronze_rows - s.silver_rows) * 100.0 / b.bronze_rows, 2) AS quarantine_pct
FROM
    (SELECT COUNT(*) AS bronze_rows FROM kobopay.bronze.transactions_raw) b,
    (SELECT COUNT(*) AS silver_rows FROM kobopay.silver.transactions) s;


-- TEST 9: Gold tables all populated
-- Expected: all counts > 0
SELECT 'failure_rate_by_bank' AS tbl, COUNT(*) AS rows FROM kobopay.gold.failure_rate_by_bank
UNION ALL
SELECT 'transfer_corridors',         COUNT(*) FROM kobopay.gold.transfer_corridors
UNION ALL
SELECT 'peak_hours',                 COUNT(*) FROM kobopay.gold.peak_hours
UNION ALL
SELECT 'suspicious_accounts',        COUNT(*) FROM kobopay.gold.suspicious_accounts
UNION ALL
SELECT 'double_charges',             COUNT(*) FROM kobopay.gold.double_charges
UNION ALL
SELECT 'failed_but_debited',         COUNT(*) FROM kobopay.gold.failed_but_debited;


-- TEST 10: Peak hours covers all 24 hours
-- Expected: 24 rows
SELECT COUNT(DISTINCT hour_wat) AS distinct_hours FROM kobopay.gold.peak_hours;


-- TEST 11: Hour_wat is WAT (UTC+1), not UTC — peak should be during Nigerian business hours
-- If this returns a row, timezone conversion is likely wrong
SELECT hour_wat, total_txns
FROM kobopay.gold.peak_hours
WHERE total_txns = (SELECT MAX(total_txns) FROM kobopay.gold.peak_hours)
  AND hour_wat NOT BETWEEN 8 AND 22;
-- Expected: 0 rows (Nigerians don't transact most at 2 AM)


-- TEST 12: No self-referencing double charges (txn_id_1 ≠ txn_id_2)
-- Expected: 0 rows
SELECT COUNT(*) AS self_matches
FROM kobopay.gold.double_charges
WHERE txn_id_1 = txn_id_2
HAVING self_matches > 0;


-- TEST 13: Idempotency check — save these counts, re-run pipeline, compare
-- Expected: same numbers both times
SELECT
    'bronze.transactions_raw'           AS tbl, COUNT(*) AS row_count FROM kobopay.bronze.transactions_raw
UNION ALL SELECT 'silver.transactions',          COUNT(*) FROM kobopay.silver.transactions
UNION ALL SELECT 'gold.transfer_corridors',      COUNT(*) FROM kobopay.gold.transfer_corridors
UNION ALL SELECT 'gold.failure_rate_by_bank',    COUNT(*) FROM kobopay.gold.failure_rate_by_bank;
