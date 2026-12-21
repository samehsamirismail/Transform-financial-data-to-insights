-- Reporting views the dashboard (or Power BI, Metabase, Superset) reads.
-- Recreated on every load so view logic ships with the code.

CREATE OR REPLACE VIEW mart.v_transactions AS
SELECT f.*, d.full_date, d.year, d.month, d.month_name, d.day_name, d.is_weekend,
       c.customer_id, c.segment, c.kyc_risk_rating, c.country_code AS home_country,
       a.account_id, a.account_type,
       m.merchant_id, m.merchant_name, m.mcc, m.category AS merchant_category,
       l.country_code, l.country_name, l.city
FROM dw.fact_transaction f
JOIN dw.dim_date     d ON d.date_key     = f.date_key
JOIN dw.dim_customer c ON c.customer_key = f.customer_key
JOIN dw.dim_account  a ON a.account_key  = f.account_key
JOIN dw.dim_merchant m ON m.merchant_key = f.merchant_key
JOIN dw.dim_location l ON l.location_key = f.location_key;

-- Headline numbers. Precision: share of flags that were real fraud.
-- Recall: share of confirmed fraud the rules caught.
CREATE OR REPLACE VIEW mart.v_fraud_kpis AS
SELECT
    count(*)                                                         AS transactions,
    sum(amount_usd)                                                  AS volume_usd,
    count(*) FILTER (WHERE is_flagged)                               AS flagged,
    sum(amount_usd) FILTER (WHERE is_flagged)                        AS flagged_usd,
    count(*) FILTER (WHERE is_confirmed_fraud)                       AS confirmed_fraud,
    sum(amount_usd) FILTER (WHERE is_confirmed_fraud)                AS confirmed_fraud_usd,
    count(*) FILTER (WHERE is_flagged AND is_confirmed_fraud)        AS true_positives,
    round(count(*) FILTER (WHERE is_flagged AND is_confirmed_fraud)::numeric
          / nullif(count(*) FILTER (WHERE is_flagged), 0), 4)        AS precision,
    round(count(*) FILTER (WHERE is_flagged AND is_confirmed_fraud)::numeric
          / nullif(count(*) FILTER (WHERE is_confirmed_fraud), 0), 4) AS recall,
    round(count(*) FILTER (WHERE is_flagged)::numeric / nullif(count(*), 0), 4) AS alert_rate
FROM dw.fact_transaction;

CREATE OR REPLACE VIEW mart.v_daily_fraud AS
SELECT d.full_date,
       count(*)                                          AS transactions,
       sum(f.amount_usd)                                 AS volume_usd,
       count(*) FILTER (WHERE f.is_flagged)              AS flagged,
       count(*) FILTER (WHERE f.is_confirmed_fraud)      AS confirmed_fraud,
       sum(f.amount_usd) FILTER (WHERE f.is_confirmed_fraud) AS confirmed_fraud_usd,
       avg(f.fraud_score)                                AS avg_score
FROM dw.fact_transaction f
JOIN dw.dim_date d ON d.date_key = f.date_key
GROUP BY d.full_date;

CREATE OR REPLACE VIEW mart.v_fraud_by_category AS
SELECT m.category AS merchant_category, m.is_high_risk_mcc,
       count(*)                                     AS transactions,
       count(*) FILTER (WHERE f.is_flagged)         AS flagged,
       count(*) FILTER (WHERE f.is_confirmed_fraud) AS confirmed_fraud,
       round(count(*) FILTER (WHERE f.is_confirmed_fraud)::numeric / count(*), 4) AS fraud_rate,
       sum(f.amount_usd) FILTER (WHERE f.is_confirmed_fraud) AS confirmed_fraud_usd
FROM dw.fact_transaction f
JOIN dw.dim_merchant m ON m.merchant_key = f.merchant_key
GROUP BY m.category, m.is_high_risk_mcc;

CREATE OR REPLACE VIEW mart.v_fraud_by_country AS
SELECT l.country_code, l.country_name,
       count(*)                                     AS transactions,
       count(*) FILTER (WHERE f.is_flagged)         AS flagged,
       count(*) FILTER (WHERE f.is_confirmed_fraud) AS confirmed_fraud,
       round(count(*) FILTER (WHERE f.is_confirmed_fraud)::numeric / count(*), 4) AS fraud_rate,
       sum(f.amount_usd) FILTER (WHERE f.is_confirmed_fraud) AS confirmed_fraud_usd
FROM dw.fact_transaction f
JOIN dw.dim_location l ON l.location_key = f.location_key
GROUP BY l.country_code, l.country_name;

CREATE OR REPLACE VIEW mart.v_fraud_by_channel_hour AS
SELECT channel, hour_of_day,
       count(*)                                   AS transactions,
       count(*) FILTER (WHERE is_confirmed_fraud) AS confirmed_fraud,
       count(*) FILTER (WHERE is_flagged)         AS flagged
FROM dw.fact_transaction
GROUP BY channel, hour_of_day;

-- How each rule performs on its own: volume and hit rate against confirmed fraud.
CREATE OR REPLACE VIEW mart.v_rule_performance AS
SELECT r.rule,
       count(*)                                     AS hits,
       count(*) FILTER (WHERE f.is_confirmed_fraud) AS confirmed_hits,
       round(count(*) FILTER (WHERE f.is_confirmed_fraud)::numeric / count(*), 4) AS precision
FROM dw.fact_transaction f
CROSS JOIN LATERAL unnest(string_to_array(f.triggered_rules, ',')) AS r(rule)
GROUP BY r.rule;

-- Analyst work queue: flagged transactions, highest score first.
CREATE OR REPLACE VIEW mart.v_alert_queue AS
SELECT transaction_id, transaction_ts, customer_id, account_id, merchant_name, merchant_category,
       country_name, city, channel, amount, currency, amount_usd, fraud_score, risk_band,
       triggered_rules, is_confirmed_fraud, fraud_type
FROM mart.v_transactions
WHERE is_flagged;

CREATE OR REPLACE VIEW mart.v_dq_latest AS
SELECT q.*
FROM audit.dq_results q
WHERE q.batch_id = (SELECT max(batch_id) FROM audit.dq_results);
