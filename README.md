# Transforms financial data to insights

An end-to-end data platform for card transactions. Raw extracts land in object storage, pass a data quality gate, move through Bronze, Silver and Gold layers built with PySpark, and are loaded into a PostgreSQL star schema. A Streamlit dashboard reads reporting views from the warehouse to show fraud patterns, rule performance, an analyst alert queue and data quality results. Airflow can schedule the whole flow daily.

Everything runs on a laptop. The data is synthetic, generated with known fraud patterns and the kinds of defects real feeds contain, so every part of the pipeline has real work to do and the fraud rules can be measured against confirmed outcomes.

![Dashboard overview](docs/images/dashboard-overview.png)

## Contents

- [Architecture](#architecture)
- [Technology stack](#technology-stack)
- [Repository layout](#repository-layout)
- [Source data](#source-data)
- [Pipeline stages](#pipeline-stages)
- [Data quality gate](#data-quality-gate)
- [Star schema](#star-schema)
- [Fraud features and scoring](#fraud-features-and-scoring)
- [Reporting views and dashboard](#reporting-views-and-dashboard)
- [Running the project](#running-the-project)
- [Configuration](#configuration)
- [Testing](#testing)
- [Design decisions](#design-decisions)
- [Limitations and next steps](#limitations-and-next-steps)

## Architecture

```mermaid
flowchart LR
    SRC[Source extracts<br/>CSV] -->|ingest| RAW

    subgraph LAKE[Object storage: SeaweedFS S3 or local disk]
        RAW[raw<br/>immutable files] -->|validate| DQ{Quality gate}
        DQ -->|pass| BR[bronze<br/>Parquet + lineage<br/>+ dq flags]
        DQ -->|fail| STOP[run stops<br/>report saved]
        BR -->|clean and conform| SI[silver<br/>typed, deduplicated,<br/>USD converted]
        SI -->|model and score| GO[gold<br/>star schema +<br/>fraud features]
    end

    GO -->|JDBC to staging,<br/>then upsert| DW[(PostgreSQL<br/>dw star schema)]
    DW --> MART[mart views]
    MART --> DASH[Streamlit dashboard]
    MART -.-> BI[Power BI / Metabase /<br/>Superset]
    DQ -. results .-> AUDIT[(audit tables)]
    AIR[Airflow DAG] -. one container per stage .-> LAKE
```

Each stage is a separate command (`python -m finpipe.cli <stage> --batch-id <id>`), so it can run on its own, be retried on its own, and be scheduled by any orchestrator. Every stage writes a row to `audit.pipeline_runs` with its status, row counts and any error.

## Technology stack

| Concern | Choice | Why |
|---|---|---|
| Processing | PySpark 4.3 (local mode, or any Spark cluster) | Same code runs on a laptop or a cluster; window functions for behavioral features |
| Object storage | SeaweedFS (S3 API), or the local filesystem | S3-compatible and open source (Apache 2.0); Spark reads it through `s3a://` |
| File format | Parquet, partitioned | Columnar, typed, compressed |
| Data quality | Rule engine in PySpark (`finpipe/quality.py`) | Rules reuse the exact parsers Silver uses, so "valid" means "Silver can process it" |
| Warehouse | PostgreSQL 16 | Star schema with primary and foreign keys, indexes, upserts in one transaction |
| Dashboard | Streamlit + Plotly | Dashboard defined in code and versioned with the pipeline |
| Orchestration | Apache Airflow 3 with DockerOperator | Each stage runs in the pipeline image, so Airflow needs no Spark or Java |
| Packaging | Docker, Docker Compose | One command brings up the full stack |
| CI | GitHub Actions | Unit and end-to-end tests against a real PostgreSQL service |

## Repository layout

```
finpipe/
  config.py        settings from environment variables
  spark.py         SparkSession factory (S3 and JDBC packages)
  generate.py      synthetic source extracts with fraud patterns and dirty rows
  ingest.py        land extracts in the raw zone (local copy or S3 upload)
  standardize.py   shared parsers: timestamps, decimals, codes, channels
  quality.py       quality gate: rules, report, pass or fail decision
  bronze.py        validated raw batch as Parquet with lineage columns
  silver.py        typed, cleaned, deduplicated, conformed tables
  gold.py          dimensions, fact table, fraud features, rule scoring
  warehouse.py     schema setup, JDBC staging load, upsert, audit records
  cli.py           command line entry point for every stage
sql/
  01_warehouse.sql schemas, star schema tables, indexes, audit tables
  02_marts.sql     reporting views used by the dashboard
dashboard/app.py   Streamlit dashboard
airflow/dags/      daily DAG, one DockerOperator task per stage
docker/            Dockerfile and SeaweedFS S3 credentials (development only)
tests/             unit tests per layer, end-to-end test, DAG test
docs/images/       dashboard screenshots
```

## Source data

`python -m finpipe.cli generate` writes six extracts, the way a card processing system would hand them over. Defaults produce about 100,000 transactions over 60 days for 2,000 customers. A fixed seed makes every run identical.

| File | Rows (default) | Content |
|---|---|---|
| `transactions.csv` | 100,449 | One row per card transaction, all fields as text |
| `customers.csv` | 2,000 | Customer profile, home country, segment, KYC risk rating |
| `accounts.csv` | 2,489 | Card accounts and their owners |
| `merchants.csv` | 400 | Merchant, MCC code and category, location |
| `fx_rates.csv` | 360 | Daily rate to USD for SAR, AED, EGP, GBP, EUR, USD |
| `fraud_labels.csv` | 1,022 | Chargebacks reported days after the transaction |

The transactions file contains the problems a real feed has.

- Values that can be fixed: four timestamp formats (ISO 8601, `yyyy-MM-dd HH:mm:ss`, `dd/MM/yyyy HH:mm:ss`, epoch seconds), thousand separators in amounts, lowercase and padded currency codes, fourteen spellings of four channels.
- Values that cannot be fixed (about 2% of rows): missing IDs, amounts like `N/A`, unknown currencies such as `XXX`, impossible dates such as `31/02/2026 25:61:00`, timestamps years in the future, unknown merchants, amounts of 25 million.
- Exact duplicate rows (about 1%), as happens when a source system re-sends a file.

Four fraud patterns are injected: card testing (bursts of small online payments on a new device), account takeover (large night-time payments from a far country on a new device), impossible travel (a card used in two countries within an hour or two), and high-risk merchants (gambling, crypto, money transfer) at night. About 85% of fraud is later reported in `fraud_labels.csv`, so, as in practice, some fraud is never confirmed.

## Pipeline stages

| Stage | Reads | Writes | What it does |
|---|---|---|---|
| `ingest` | source folder | `raw/<dataset>/batch_id=<id>/` | Copies or uploads every extract unchanged. Fails if one is missing. |
| `validate` | raw | `_dq_reports/`, `audit.dq_results` | Runs the quality gate. Stops the run if it fails. |
| `bronze` | raw | `bronze/<dataset>/_batch_id=<id>/` | Stores the batch as Parquet with `dq_passed`, `dq_failed_rules`, `_source_file`, `_ingested_at`, `_batch_id`. Rejected rows stay here as the quarantine. |
| `silver` | bronze (passed rows) | `silver/<table>/` | Parses types, normalizes codes, removes duplicates keeping the latest version, converts to USD, links each transaction to its customer, masks personal data. |
| `gold` | silver | `gold/<table>/` | Builds the dimensions and the fact table, computes behavioral features and the fraud score, attaches confirmed labels. |
| `load` | gold | `staging.*`, then `dw.*` | Spark writes staging tables over JDBC; one SQL transaction upserts dimensions, then the fact. |

Batches are identified by a UTC timestamp such as `20261201T000000Z`. Raw files are never changed, so any batch can be replayed. Re-running a batch overwrites only its own Bronze partition and updates warehouse rows in place, which makes every stage safe to retry.

Silver cleaning in detail:

- Timestamps in any of the four accepted formats become UTC `TIMESTAMP`.
- Amounts lose thousand separators and become `DECIMAL(18,2)`. Refunds get a negative `signed_amount_usd`.
- Currency, type, status and country codes are trimmed and uppercased. Channel spellings map to `POS`, `ONLINE`, `ATM` or `MOBILE`.
- Duplicates are removed per natural key, keeping the most recently ingested row.
- Amounts convert to USD with the same-day rate, falling back to the latest known rate if the FX feed has a gap.
- Customer email is masked (`s***@example.com`) and date of birth is reduced to an age band before anything reaches the warehouse.

## Data quality gate

Validation runs on the raw files before any processing. It uses the same parsing expressions Silver uses, so a row passes only if Silver can turn it into clean typed data.

There are two levels of check.

1. Dataset checks are fatal: every required column is present and the file is not empty.
2. Row rules each return true for a valid row. A row that breaks any rule with severity `error` is rejected. Rules with severity `warn` are counted but do not reject.

The batch fails when the share of rejected rows in any dataset exceeds `DQ_MAX_ERROR_RATE` (5% by default). A failed batch writes its report and audit rows, writes nothing to Bronze, and the command exits with code 2, which fails the Airflow task without retries.

| Dataset | Rule | Severity |
|---|---|---|
| transactions | `transaction_id_not_null`, `account_id_not_null`, `merchant_id_not_null` | error |
| transactions | `transaction_ts_parseable`, `transaction_ts_not_future` | error |
| transactions | `amount_parseable`, `amount_in_range` (0.01 to 1,000,000) | error |
| transactions | `currency_known` (has an FX rate) | error |
| transactions | `transaction_type_valid` | error |
| transactions | `account_exists`, `merchant_exists` (referential integrity) | error |
| transactions | `transaction_id_unique` (re-sends are removed in Silver) | warn |
| customers | `customer_id_not_null`, `customer_id_unique`, `country_code_not_null` | error |
| accounts | `account_id_not_null`, `account_id_unique`, `customer_id_not_null`, `customer_exists` | error |
| merchants | `merchant_id_not_null`, `merchant_id_unique`, `mcc_is_4_digits` | error |
| fx_rates | `rate_date_parseable`, `rate_positive`, `currency_not_null` | error |
| fraud_labels | `transaction_id_not_null`, `reported_at_parseable` | error |

Each problem is reported by exactly one rule. For example, an amount of `N/A` fails `amount_parseable` only, not also `amount_in_range`. On the default data set the gate rejects 1,985 of 100,449 transaction rows (1.98%) and the batch passes.

Results go to three places: a JSON report in the lake (`_dq_reports/batch_id=<id>/`), the `audit.dq_results` table, and the Data quality tab of the dashboard.

## Star schema

```mermaid
erDiagram
    fact_transaction }o--|| dim_date : date_key
    fact_transaction }o--|| dim_customer : customer_key
    fact_transaction }o--|| dim_account : account_key
    fact_transaction }o--|| dim_merchant : merchant_key
    fact_transaction }o--|| dim_location : location_key

    fact_transaction {
        text transaction_id PK
        int date_key FK
        bigint customer_key FK
        bigint account_key FK
        bigint merchant_key FK
        bigint location_key FK
        timestamp transaction_ts
        numeric amount_usd
        bigint txn_count_1h
        double amount_zscore_30d
        boolean country_changed_fast
        int fraud_score
        boolean is_flagged
        text triggered_rules
        boolean is_confirmed_fraud
    }
    dim_customer {
        bigint customer_key PK
        text customer_id
        text segment
        text kyc_risk_rating
        text country_code
    }
    dim_account {
        bigint account_key PK
        text account_id
        text account_type
    }
    dim_merchant {
        bigint merchant_key PK
        text merchant_id
        text mcc
        text category
        boolean is_high_risk_mcc
    }
    dim_location {
        bigint location_key PK
        text country_code
        text country_name
        text city
    }
    dim_date {
        int date_key PK
        date full_date
        boolean is_weekend
    }
```

- Grain of the fact table: one row per unique transaction.
- Surrogate keys are `xxhash64` of the natural key. They are stable across runs, so the warehouse can upsert without a lookup.
- Each dimension has an "Unknown" member with key `-1`. A fact whose reference row was rejected points there, so foreign keys always hold and no fact is dropped.
- `dim_date` marks Friday and Saturday as the weekend, as in Saudi Arabia and most of the GCC.
- The full column list, with comments, is in [`sql/01_warehouse.sql`](sql/01_warehouse.sql).

## Fraud features and scoring

Features are computed per account with Spark window functions. They look only at the account's past, the same information a real-time scoring service would have.

| Feature | Definition |
|---|---|
| `txn_count_1h` | Transactions on the account in the last hour, including this one |
| `amount_usd_24h` | Amount spent in the last 24 hours |
| `amount_zscore_30d` | Standard deviations above the account's 30 day average (needs 5 prior transactions) |
| `minutes_since_prev_txn` | Gap since the previous transaction |
| `country_changed_fast` | Country differs from the previous transaction, less than 2 hours later |
| `is_new_device` | First use of a device on an account with more than 5 earlier transactions |
| `is_foreign` | Transaction country differs from the customer's home country |
| `is_night` | Between 00:00 and 05:00 UTC |
| `is_high_risk_mcc` | Merchant code 4829 (money transfer), 6051 (crypto, quasi cash) or 7995 (gambling) |

The score is a transparent rule set. Each rule that fires adds points, capped at 100. A score of 50 or more (`FRAUD_SCORE_THRESHOLD`) flags the transaction for review. Bands are LOW (below 40), MEDIUM (40 to 69) and HIGH (70 and above). The names of the rules that fired are stored with every transaction, so an investigator can see why it was flagged.

| Rule | Points | Fires when |
|---|---|---|
| `velocity_1h` | 35 | 5 or more transactions within an hour |
| `micro_amount_burst` | 30 | During such a burst, amount below 10 USD |
| `impossible_travel` | 35 | `country_changed_fast` |
| `amount_spike` | 25 | Z-score of 4 or more and at least 200 USD |
| `new_device_high_value` | 20 | New device and at least 300 USD |
| `foreign_high_value` | 20 | Abroad and at least 500 USD |
| `high_risk_mcc_night` | 30 | High-risk merchant at night |
| `night_high_value` | 15 | At night and at least 1,000 USD |

Measured against the chargeback labels on the default data set:

| Metric | Value |
|---|---|
| Transactions scored | 97,486 |
| Flagged | 763 (0.78% alert rate) |
| Confirmed fraud | 1,022 |
| Precision | 82.3% |
| Recall | 61.5% |

The rules were not tuned to these numbers. They are a baseline. The Rule performance tab shows where to work next: `amount_spike` and `impossible_travel` fire often with low precision, while the burst rules are precise but miss the first few transactions of each burst, because the features only look backwards.

## Reporting views and dashboard

The dashboard, and any BI tool, reads only views in the `mart` schema. View logic ships with the code and is recreated on every load.

| View | Purpose |
|---|---|
| `mart.v_transactions` | Fact joined to every dimension, for ad hoc analysis |
| `mart.v_fraud_kpis` | Volume, flagged, confirmed, precision, recall, alert rate |
| `mart.v_daily_fraud` | Daily trend of flags, confirmed fraud and losses |
| `mart.v_fraud_by_category` | Fraud rate and losses by merchant category |
| `mart.v_fraud_by_country` | Fraud rate and losses by transaction country |
| `mart.v_fraud_by_channel_hour` | Fraud by channel and hour of day |
| `mart.v_rule_performance` | Hits, confirmed hits and precision per rule |
| `mart.v_alert_queue` | Flagged transactions with context, for analysts |
| `mart.v_dq_latest` | Quality results of the latest batch |

The Streamlit dashboard has five tabs: Overview, Where and when, Rule performance, Alert queue (filter by risk band and amount, export to CSV), and Data quality (gate results and recent pipeline runs).

| Where and when | Rule performance |
|---|---|
| ![Patterns](docs/images/dashboard-patterns.png) | ![Rules](docs/images/dashboard-rules.png) |

| Alert queue | Data quality |
|---|---|
| ![Alerts](docs/images/dashboard-alerts.png) | ![Quality](docs/images/dashboard-quality.png) |

## Running the project

### Option 1: Docker Compose

Requires Docker with Compose v2 and at least 4 GB of memory for Docker.

```bash
cp .env.example .env        # change the passwords outside a laptop
make demo                   # builds the image, starts the stack, generates data, runs every stage
```

Then open:

- Dashboard: http://localhost:8501
- Warehouse: `postgresql://postgres:postgres@localhost:5432/warehouse`
- S3 endpoint (SeaweedFS): http://localhost:8333, bucket `lake`

Run single stages or new batches with `docker compose run --rm pipeline <command>`. For example, `docker compose run --rm pipeline run` processes a new batch.

The first build downloads the Hadoop S3 connector and the AWS SDK into the image. This takes a few minutes and makes the image large (about 5 GB unpacked, mostly Spark, Java and the AWS SDK), but later starts need no downloads.

### Option 2: Airflow

```bash
make airflow                # Airflow UI on http://localhost:8080 (local mode, no login)
```

The DAG `financial_transactions_pipeline` runs daily with `ingest >> validate >> bronze >> silver >> gold >> load`. The run timestamp becomes the batch id. Each task starts a container from `finpipe:latest` through a Docker socket proxy, which limits Airflow to the container and image parts of the Docker API. Generate source data first with `docker compose run --rm pipeline generate`.

### Option 3: Local, without Docker

Requires Python 3.12 or later, Java 17 or later, and a PostgreSQL server.

```bash
make setup                                   # virtualenv with all dependencies
createdb warehouse                           # or set PG_* to an existing database
make local-run                               # generate data, run every stage (about 1 minute)
make dashboard                               # http://localhost:8501
```

By default the lake is `data/lake` on the local disk. Set `LAKE_ROOT=s3a://lake` and the `S3_*` variables to use an S3 endpoint instead.

### Commands

```bash
python -m finpipe.cli generate [--transactions N] [--customers N] [--seed N]
python -m finpipe.cli run [--batch-id ID]        # every stage
python -m finpipe.cli <stage> --batch-id ID      # ingest, validate, bronze, silver, gold, load
python -m finpipe.cli init-warehouse             # create or update tables and views
```

## Configuration

All settings are environment variables. Defaults suit a local run.

| Variable | Default | Purpose |
|---|---|---|
| `SOURCE_DIR` | `data/source` | Where source extracts are picked up |
| `LAKE_ROOT` | `data/lake` | Lake root: a local path or `s3a://bucket` |
| `S3_ENDPOINT` | `http://localhost:8333` | S3 endpoint when the lake is on S3 |
| `S3_ACCESS_KEY`, `S3_SECRET_KEY` | empty | S3 credentials |
| `PG_HOST`, `PG_PORT`, `PG_DB` | `localhost`, `5432`, `warehouse` | Warehouse location |
| `PG_USER`, `PG_PASSWORD` | `postgres`, `postgres` | Warehouse credentials |
| `SPARK_MASTER` | `local[*]` | Spark master URL |
| `SPARK_SHUFFLE_PARTITIONS` | `8` | Shuffle partitions |
| `DQ_MAX_ERROR_RATE` | `0.05` | Highest share of rejected rows a batch may have |
| `FRAUD_SCORE_THRESHOLD` | `50` | Score at which a transaction is flagged |

## Testing

```bash
make test        # or: python -m pytest -q
```

| Test file | Covers |
|---|---|
| `test_generate.py` | Same seed gives identical files; fraud labels and defects are present |
| `test_quality.py` | Each defect is caught by exactly one rule; the gate fails above the threshold; missing columns are fatal; referential checks |
| `test_silver.py` | Parsing of every format, channel mapping, deduplication, USD conversion, refunds, FX fallback, data masking |
| `test_gold.py` | Velocity, impossible travel and night rules give the expected score; surrogate keys match their dimensions; unknown members exist |
| `test_end_to_end.py` | Full run into a real PostgreSQL: row counts, every fact joins every dimension, audit records, idempotent re-run, a failed gate leaves the warehouse untouched |
| `test_dag.py` | The Airflow DAG imports and chains the stages in order (skipped when Airflow is not installed) |

The end-to-end tests create and drop their own database and are skipped when no PostgreSQL server is reachable. GitHub Actions runs the whole suite on every push with a PostgreSQL service container.

## Design decisions

- Validation runs before processing, on raw text, using the Silver parsers. A row that passes the gate is guaranteed to convert cleanly, and nothing touches Bronze until the batch is accepted.
- Bronze keeps rejected rows next to accepted ones, flagged. The quarantine is then a query, not a separate copy, and nothing the source sent is lost.
- The warehouse load goes through staging tables and a single transaction. Dashboards never see half of a batch, and a failed load leaves the previous state intact.
- Hash-based surrogate keys remove the need for key lookups and make reloads deterministic.
- Unknown members keep referential integrity strict without dropping facts.
- Fraud scoring is rule based and explainable. It gives investigators a reason for each alert and gives any future machine learning model a measured baseline to beat.
- Personal data is minimized in Silver: email masked, date of birth reduced to an age band.
- Airflow runs each stage in the pipeline image. The scheduler stays light, and the same image runs locally, in CI, and in production.
- Every stage records its run in `audit.pipeline_runs`, so failures and row counts are visible in the warehouse and on the dashboard.

## Limitations and next steps

- Silver and Gold are rebuilt in full on each run. This is fine for millions of rows. Beyond that, move the lake to Delta Lake or Apache Iceberg and switch to incremental `MERGE` with a lookback window for the time-based features.
- Customer and merchant dimensions keep only the latest version (SCD type 1). Tracking history, such as KYC rating changes, needs SCD type 2.
- `is_night` uses UTC hours. Using the customer's local time zone would make it more accurate.
- The S3 credentials in `docker/seaweedfs/s3.json` and the default passwords are for local use only. In production, use a secrets manager and TLS on every endpoint.
- The fraud rules are a baseline. A next step is a supervised model (for example gradient boosted trees) trained on the Gold features and the chargeback labels, with the rules kept as guardrails.
- Data quality rules are code. If business users need to own them, they can move to a declarative tool such as Great Expectations or Soda, keeping the same gate logic.
