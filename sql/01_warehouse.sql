-- Warehouse schema: star schema in "dw", audit tables in "audit".
-- Idempotent: safe to run on every pipeline start.
-- All timestamps are UTC.

CREATE SCHEMA IF NOT EXISTS staging;
CREATE SCHEMA IF NOT EXISTS dw;
CREATE SCHEMA IF NOT EXISTS mart;
CREATE SCHEMA IF NOT EXISTS audit;

-- Dimensions --------------------------------------------------------------

CREATE TABLE IF NOT EXISTS dw.dim_date (
    date_key      INTEGER PRIMARY KEY,          -- yyyymmdd
    full_date     DATE    NOT NULL UNIQUE,
    year          INTEGER NOT NULL,
    quarter       INTEGER NOT NULL,
    month         INTEGER NOT NULL,
    month_name    TEXT    NOT NULL,
    day_of_month  INTEGER NOT NULL,
    day_of_week   INTEGER NOT NULL,             -- 0 = Monday
    day_name      TEXT    NOT NULL,
    is_weekend    BOOLEAN NOT NULL               -- Friday and Saturday
);

CREATE TABLE IF NOT EXISTS dw.dim_customer (
    customer_key     BIGINT PRIMARY KEY,         -- xxhash64(customer_id); -1 = unknown
    customer_id      TEXT NOT NULL UNIQUE,
    full_name        TEXT,
    email_masked     TEXT,
    age_band         TEXT,
    country_code     TEXT,
    city             TEXT,
    segment          TEXT,
    kyc_risk_rating  TEXT,
    customer_since   DATE,
    updated_at       TIMESTAMP NOT NULL DEFAULT now()
);

CREATE TABLE IF NOT EXISTS dw.dim_account (
    account_key     BIGINT PRIMARY KEY,
    account_id      TEXT NOT NULL UNIQUE,
    customer_key    BIGINT,                      -- soft link to dim_customer
    account_type    TEXT,
    account_status  TEXT,
    opened_date     DATE,
    updated_at      TIMESTAMP NOT NULL DEFAULT now()
);

CREATE TABLE IF NOT EXISTS dw.dim_merchant (
    merchant_key      BIGINT PRIMARY KEY,
    merchant_id       TEXT NOT NULL UNIQUE,
    merchant_name     TEXT,
    mcc               TEXT,
    category          TEXT,
    is_high_risk_mcc  BOOLEAN,
    country_code      TEXT,
    city              TEXT,
    updated_at        TIMESTAMP NOT NULL DEFAULT now()
);

CREATE TABLE IF NOT EXISTS dw.dim_location (
    location_key  BIGINT PRIMARY KEY,
    country_code  TEXT NOT NULL,
    country_name  TEXT,
    city          TEXT,
    updated_at    TIMESTAMP NOT NULL DEFAULT now()
);

-- Fact --------------------------------------------------------------------

CREATE TABLE IF NOT EXISTS dw.fact_transaction (
    transaction_id          TEXT PRIMARY KEY,
    date_key                INTEGER NOT NULL REFERENCES dw.dim_date (date_key),
    customer_key            BIGINT  NOT NULL REFERENCES dw.dim_customer (customer_key),
    account_key             BIGINT  NOT NULL REFERENCES dw.dim_account (account_key),
    merchant_key            BIGINT  NOT NULL REFERENCES dw.dim_merchant (merchant_key),
    location_key            BIGINT  NOT NULL REFERENCES dw.dim_location (location_key),
    transaction_ts          TIMESTAMP NOT NULL,
    hour_of_day             INTEGER,
    transaction_type        TEXT,
    channel                 TEXT,
    status                  TEXT,
    currency                TEXT,
    amount                  NUMERIC(18, 2),
    fx_rate_to_usd          NUMERIC(18, 8),
    amount_usd              NUMERIC(18, 2),
    signed_amount_usd       NUMERIC(18, 2),
    device_id               TEXT,
    -- behavioral features
    txn_count_1h            BIGINT,
    amount_usd_24h          NUMERIC(18, 2),
    minutes_since_prev_txn  DOUBLE PRECISION,
    amount_zscore_30d       DOUBLE PRECISION,
    country_changed_fast    BOOLEAN,
    is_new_device           BOOLEAN,
    is_foreign              BOOLEAN,
    is_night                BOOLEAN,
    is_high_risk_mcc        BOOLEAN,
    -- rule-based scoring
    fraud_score             INTEGER NOT NULL CHECK (fraud_score BETWEEN 0 AND 100),
    risk_band               TEXT    NOT NULL,
    is_flagged              BOOLEAN NOT NULL,
    triggered_rules         TEXT,                -- comma separated rule names
    -- confirmed outcome (chargeback feed)
    is_confirmed_fraud      BOOLEAN NOT NULL,
    fraud_type              TEXT,
    fraud_reported_at       TIMESTAMP,
    batch_id                TEXT,
    updated_at              TIMESTAMP NOT NULL DEFAULT now()
);

CREATE INDEX IF NOT EXISTS ix_fact_date      ON dw.fact_transaction (date_key);
CREATE INDEX IF NOT EXISTS ix_fact_customer  ON dw.fact_transaction (customer_key);
CREATE INDEX IF NOT EXISTS ix_fact_merchant  ON dw.fact_transaction (merchant_key);
CREATE INDEX IF NOT EXISTS ix_fact_location  ON dw.fact_transaction (location_key);
CREATE INDEX IF NOT EXISTS ix_fact_flagged   ON dw.fact_transaction (fraud_score DESC) WHERE is_flagged;

-- Audit -------------------------------------------------------------------

CREATE TABLE IF NOT EXISTS audit.pipeline_runs (
    run_id       BIGSERIAL PRIMARY KEY,
    batch_id     TEXT NOT NULL,
    stage        TEXT NOT NULL,
    status       TEXT NOT NULL,                  -- RUNNING, SUCCESS, FAILED
    started_at   TIMESTAMP NOT NULL DEFAULT now(),
    finished_at  TIMESTAMP,
    row_counts   JSONB,
    message      TEXT
);

CREATE TABLE IF NOT EXISTS audit.dq_results (
    batch_id      TEXT NOT NULL,
    dataset       TEXT NOT NULL,
    rule          TEXT NOT NULL,
    severity      TEXT NOT NULL,
    description   TEXT,
    failed_rows   BIGINT NOT NULL,
    total_rows    BIGINT NOT NULL,
    failure_rate  DOUBLE PRECISION NOT NULL,
    batch_passed  BOOLEAN NOT NULL,
    checked_at    TIMESTAMP NOT NULL,
    PRIMARY KEY (batch_id, dataset, rule)
);
