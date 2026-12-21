"""Full pipeline against a real PostgreSQL. Skipped when no server is reachable.

Uses PG_HOST / PG_PORT / PG_USER / PG_PASSWORD and creates a throwaway database.
"""

from dataclasses import replace

import psycopg
import pytest

from finpipe.cli import run_all
from finpipe.config import Settings
from finpipe.generate import generate
from finpipe.warehouse import connect

TEST_DB = "finpipe_e2e"


@pytest.fixture
def e2e_settings(tmp_path, spark):
    base = Settings(source_dir=tmp_path / "source", lake_root=str(tmp_path / "lake"), spark_master="local[2]")
    admin = f"host={base.pg_host} port={base.pg_port} dbname=postgres user={base.pg_user} password={base.pg_password}"
    try:
        with psycopg.connect(admin, autocommit=True, connect_timeout=3) as conn:
            conn.execute(f"DROP DATABASE IF EXISTS {TEST_DB} WITH (FORCE)")
            conn.execute(f"CREATE DATABASE {TEST_DB}")
    except psycopg.OperationalError as exc:
        pytest.skip(f"PostgreSQL not reachable: {exc}")
    return replace(base, pg_db=TEST_DB)


def scalar(settings, sql):
    with connect(settings) as conn:
        return conn.execute(sql).fetchone()[0]


def test_pipeline_end_to_end(e2e_settings):
    generate(e2e_settings.source_dir, n_transactions=4000, n_customers=300, n_merchants=60, days=20, seed=3)
    run_all(e2e_settings, "20261201T000000Z")

    facts = scalar(e2e_settings, "SELECT count(*) FROM dw.fact_transaction")
    assert 3800 < facts < 4000  # rejects and duplicates removed
    assert scalar(e2e_settings, "SELECT count(*) FROM dw.fact_transaction WHERE is_confirmed_fraud") > 0
    assert scalar(e2e_settings, "SELECT precision FROM mart.v_fraud_kpis") is not None
    assert scalar(e2e_settings, "SELECT count(*) FROM mart.v_transactions") == facts  # every fact joins every dim
    assert scalar(e2e_settings, "SELECT count(*) FROM audit.pipeline_runs WHERE status = 'SUCCESS'") == 6
    assert scalar(e2e_settings, "SELECT bool_and(batch_passed) FROM audit.dq_results")

    # Re-running the same batch is idempotent.
    run_all(e2e_settings, "20261201T000000Z")
    assert scalar(e2e_settings, "SELECT count(*) FROM dw.fact_transaction") == facts


def test_failed_gate_stops_the_run(e2e_settings):
    generate(e2e_settings.source_dir, n_transactions=1000, n_customers=100, n_merchants=30, days=10, seed=4)
    strict = replace(e2e_settings, dq_max_error_rate=0.001)
    from finpipe.quality import QualityGateError

    with pytest.raises(QualityGateError):
        run_all(strict, "20261202T000000Z")
    assert scalar(strict, "SELECT count(*) FROM dw.fact_transaction") == 0
    assert scalar(strict, "SELECT status FROM audit.pipeline_runs WHERE stage = 'validate'") == "FAILED"
    assert scalar(strict, "SELECT count(*) FROM audit.dq_results WHERE NOT batch_passed") > 0
