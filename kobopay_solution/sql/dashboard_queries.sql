-- =============================================================
-- KoboPay HackDecember 2026 — Dashboard SQL Queries
-- All queries run on gold tables in Unity Catalog: kobopay.gold.*
-- Lagos time (WAT = UTC+1) is pre-computed in silver.transactions
-- =============================================================

-- ─────────────────────────────────────────────────────────────
-- DASHBOARD 1: Failure Rate by Bank (Q1)
-- Use: Bar chart — bank_name on X, failure_rate_pct on Y
--      Add dec_failure_rate_pct as a second series to show December trend
-- ─────────────────────────────────────────────────────────────

SELECT
    bank_name,
    total_txns,
    failed_txns,
    failure_rate_pct,
    dec_total,
    dec_failed,
    dec_failure_rate_pct,
    -- Rank worst to best
    RANK() OVER (ORDER BY failure_rate_pct DESC) AS failure_rank
FROM kobopay.gold.failure_rate_by_bank
ORDER BY failure_rate_pct DESC;


-- Why do transactions fail? (failure reason breakdown)
SELECT
    reason_code,
    reason_description,
    reason_category,
    is_retryable,
    COUNT(*) AS failed_count,
    ROUND(COUNT(*) * 100.0 / SUM(COUNT(*)) OVER (), 2) AS pct_of_all_failures
FROM kobopay.silver.transactions
WHERE status = 'FAILED'
  AND failure_reason_code IS NOT NULL
GROUP BY reason_code, reason_description, reason_category, is_retryable
ORDER BY failed_count DESC;


-- ─────────────────────────────────────────────────────────────
-- DASHBOARD 2: Top Transfer Corridors (Q2)
-- Use: Horizontal bar chart — corridor on Y, total_transfers on X
--      Filter to top 15 corridors for readability
-- ─────────────────────────────────────────────────────────────

SELECT
    corridor,
    sender_state,
    dest_state,
    total_transfers,
    ROUND(total_amount_ngn / 1e6, 2)       AS total_amount_millions_ngn,
    dec_transfers,
    ROUND(dec_transfers * 100.0 / total_transfers, 1) AS dec_pct_of_corridor
FROM kobopay.gold.transfer_corridors
ORDER BY total_transfers DESC
LIMIT 15;


-- Month-over-month comparison: November vs December
SELECT
    corridor,
    SUM(CASE WHEN txn_date < '2026-12-01' THEN 1 ELSE 0 END) AS nov_transfers,
    SUM(CASE WHEN txn_date >= '2026-12-01' THEN 1 ELSE 0 END) AS dec_transfers,
    ROUND(
        (SUM(CASE WHEN txn_date >= '2026-12-01' THEN 1.0 ELSE 0 END) /
         NULLIF(SUM(CASE WHEN txn_date < '2026-12-01' THEN 1.0 ELSE 0 END), 0) - 1) * 100,
        1
    ) AS pct_change
FROM kobopay.silver.transactions
WHERE txn_type = 'TRANSFER'
  AND status = 'SUCCESS'
  AND sender_state IS NOT NULL
  AND dest_state IS NOT NULL
  AND UPPER(TRIM(sender_state)) != UPPER(TRIM(dest_state))
GROUP BY corridor
ORDER BY dec_transfers DESC
LIMIT 15;


-- ─────────────────────────────────────────────────────────────
-- DASHBOARD 3: Peak Hours (Q3)
-- Use: Line chart or area chart — hour_wat on X, total_txns on Y
--      Overlay dec_txns to show festive rush
-- ─────────────────────────────────────────────────────────────

SELECT
    hour_wat,
    total_txns,
    dec_txns,
    failed_txns,
    failure_rate_pct,
    ROUND(total_amount_ngn / 1e6, 2) AS total_amount_millions_ngn,
    -- Label the hour nicely
    LPAD(CAST(hour_wat AS STRING), 2, '0') || ':00 WAT' AS hour_label
FROM kobopay.gold.peak_hours
ORDER BY hour_wat;


-- Daily transaction volume trend (November vs December)
SELECT
    txn_date,
    COUNT(*) AS total_txns,
    SUM(CASE WHEN status = 'FAILED' THEN 1 ELSE 0 END) AS failed_txns,
    ROUND(SUM(CASE WHEN status = 'FAILED' THEN 1.0 ELSE 0 END) / COUNT(*) * 100, 2) AS failure_rate_pct,
    SUM(amount_ngn) AS total_amount_ngn
FROM kobopay.silver.transactions
GROUP BY txn_date
ORDER BY txn_date;


-- ─────────────────────────────────────────────────────────────
-- DASHBOARD 4: Suspicious Accounts (Q4)
-- Use: Table — show sender_user_id, flags, flag_count
-- ─────────────────────────────────────────────────────────────

SELECT
    s.sender_user_id,
    u.full_name,
    u.state,
    u.kyc_tier,
    s.flags,
    s.flag_count,
    -- How much have they transacted in total?
    COUNT(t.txn_id) AS total_txns,
    SUM(t.amount_ngn) AS total_amount_ngn,
    SUM(CASE WHEN t.status = 'FAILED' THEN 1 ELSE 0 END) AS failed_txns
FROM kobopay.gold.suspicious_accounts s
LEFT JOIN kobopay.silver.transactions t ON s.sender_user_id = t.sender_user_id
LEFT JOIN kobopay.bronze.users u ON s.sender_user_id = u.user_id
GROUP BY s.sender_user_id, u.full_name, u.state, u.kyc_tier, s.flags, s.flag_count
ORDER BY s.flag_count DESC, failed_txns DESC;


-- How many accounts flagged per rule?
SELECT
    flag,
    COUNT(DISTINCT sender_user_id) AS flagged_accounts
FROM (
    SELECT sender_user_id, EXPLODE(flags) AS flag
    FROM kobopay.gold.suspicious_accounts
)
GROUP BY flag
ORDER BY flagged_accounts DESC;


-- ─────────────────────────────────────────────────────────────
-- ⭐ BONUS 1: Double Charges
-- Use: KPI card — total pairs, total amount, affected wallets
-- ─────────────────────────────────────────────────────────────

-- Summary KPIs
SELECT
    COUNT(*)                                   AS double_charge_pairs,
    COUNT(DISTINCT sender_wallet_id)           AS affected_wallets,
    SUM(amount_ngn)                            AS total_duplicate_amount_ngn,
    ROUND(SUM(amount_ngn) / 1e6, 2)           AS total_duplicate_amount_millions_ngn,
    AVG(seconds_apart)                         AS avg_seconds_between_charges,
    MIN(seconds_apart)                         AS min_seconds_between_charges
FROM kobopay.gold.double_charges;


-- Detail view: largest double charges
SELECT
    sender_wallet_id,
    txn_id_1,
    txn_id_2,
    amount_ngn,
    time_1,
    time_2,
    seconds_apart
FROM kobopay.gold.double_charges
ORDER BY amount_ngn DESC
LIMIT 20;


-- ─────────────────────────────────────────────────────────────
-- ⭐ BONUS 2: Failed but Debited
-- Use: KPI card — count, total money lost
-- ─────────────────────────────────────────────────────────────

-- Summary KPIs
SELECT
    COUNT(*)                                   AS failed_but_debited_count,
    COUNT(DISTINCT sender_user_id)             AS affected_customers,
    COUNT(DISTINCT bank_name)                  AS banks_involved,
    SUM(amount_ngn)                            AS total_lost_ngn,
    ROUND(SUM(amount_ngn) / 1e6, 2)           AS total_lost_millions_ngn,
    AVG(amount_ngn)                            AS avg_amount_ngn
FROM kobopay.gold.failed_but_debited;


-- By bank: which bank causes the most failed+debited?
SELECT
    bank_name,
    COUNT(*)                   AS txn_count,
    SUM(amount_ngn)            AS total_lost_ngn,
    AVG(amount_ngn)            AS avg_lost_ngn
FROM kobopay.gold.failed_but_debited
GROUP BY bank_name
ORDER BY total_lost_ngn DESC;


-- By failure reason
SELECT
    failure_reason_desc,
    failure_reason_category,
    failure_is_retryable,
    COUNT(*)        AS txn_count,
    SUM(amount_ngn) AS total_lost_ngn
FROM kobopay.gold.failed_but_debited
WHERE failure_reason_desc IS NOT NULL
GROUP BY failure_reason_desc, failure_reason_category, failure_is_retryable
ORDER BY total_lost_ngn DESC;


-- ─────────────────────────────────────────────────────────────
-- EXECUTIVE SUMMARY VIEW (single query for the board slide)
-- ─────────────────────────────────────────────────────────────

SELECT
    'Worst bank (failure rate)'   AS metric,
    CONCAT(bank_name, ' (', CAST(failure_rate_pct AS STRING), '%)') AS value
FROM kobopay.gold.failure_rate_by_bank
ORDER BY failure_rate_pct DESC LIMIT 1

UNION ALL

SELECT
    'Top corridor'                AS metric,
    CONCAT(corridor, ' (', CAST(total_transfers AS STRING), ' transfers)') AS value
FROM kobopay.gold.transfer_corridors
ORDER BY total_transfers DESC LIMIT 1

UNION ALL

SELECT
    'Peak hour (WAT)'             AS metric,
    CONCAT(CAST(hour_wat AS STRING), ':00 (', CAST(total_txns AS STRING), ' txns)') AS value
FROM kobopay.gold.peak_hours
ORDER BY total_txns DESC LIMIT 1

UNION ALL

SELECT
    'Suspicious accounts'         AS metric,
    CAST(COUNT(*) AS STRING)      AS value
FROM kobopay.gold.suspicious_accounts

UNION ALL

SELECT
    '⭐ Double charge pairs'      AS metric,
    CONCAT(CAST(COUNT(*) AS STRING), ' pairs (₦', CAST(ROUND(SUM(amount_ngn)/1e6,1) AS STRING), 'M)') AS value
FROM kobopay.gold.double_charges

UNION ALL

SELECT
    '⭐ Failed+debited'           AS metric,
    CONCAT(CAST(COUNT(*) AS STRING), ' txns (₦', CAST(ROUND(SUM(amount_ngn)/1e6,1) AS STRING), 'M lost)') AS value
FROM kobopay.gold.failed_but_debited;
