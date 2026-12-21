"""Warehouse: PostgreSQL star schema, loaded from gold.

Load pattern, per run:

1. Spark writes each gold table to a staging table over JDBC (bulk, parallel).
2. One SQL transaction upserts staging into dw.* (dimensions first, then the
   fact), keyed on each table's primary key. Either every table moves to the
   new state or none does, so dashboards never see a half-loaded batch.

Runs are idempotent: reloading the same batch updates rows in place.
"""

from __future__ import annotations

import json
import logging
from contextlib import contextmanager
from datetime import datetime
from typing import Iterator

import psycopg
from psycopg import sql
from pyspark.sql import SparkSession

from finpipe.config import ROOT, Settings
from finpipe.gold import GOLD_TABLES, read_gold

log = logging.getLogger(__name__)
SQL_DIR = ROOT / "sql"


def connect(settings: Settings) -> psycopg.Connection:
    return psycopg.connect(settings.pg_conninfo, options="-c timezone=UTC")


def apply_schema(settings: Settings) -> None:
    with connect(settings) as conn:
        for path in sorted(SQL_DIR.glob("*.sql")):
            conn.execute(path.read_text())
            log.info("Applied %s", path.name)


def _primary_key(conn: psycopg.Connection, schema: str, table: str) -> list[str]:
    rows = conn.execute(
        """
        SELECT a.attname
        FROM pg_index i
        JOIN pg_attribute a ON a.attrelid = i.indrelid AND a.attnum = ANY (i.indkey)
        WHERE i.indrelid = %s::regclass AND i.indisprimary
        """,
        (f"{schema}.{table}",),
    ).fetchall()
    return [r[0] for r in rows]


def _columns(conn: psycopg.Connection, schema: str, table: str) -> list[str]:
    rows = conn.execute(
        "SELECT column_name FROM information_schema.columns WHERE table_schema = %s AND table_name = %s "
        "ORDER BY ordinal_position",
        (schema, table),
    ).fetchall()
    return [r[0] for r in rows]


def upsert(conn: psycopg.Connection, table: str) -> int:
    """Merge staging.<table> into dw.<table> on the primary key. Returns affected rows."""
    target_cols = _columns(conn, "dw", table)
    cols = [c for c in _columns(conn, "staging", table) if c in target_cols]
    pk = _primary_key(conn, "dw", table)
    updates = [c for c in cols if c not in pk]
    set_clause = [sql.SQL("{} = EXCLUDED.{}").format(sql.Identifier(c), sql.Identifier(c)) for c in updates]
    if "updated_at" in target_cols:
        set_clause.append(sql.SQL("updated_at = now()"))
    query = sql.SQL(
        "INSERT INTO dw.{t} ({cols}) SELECT {cols} FROM staging.{t} "
        "ON CONFLICT ({pk}) DO UPDATE SET {sets}"
    ).format(
        t=sql.Identifier(table),
        cols=sql.SQL(", ").join(map(sql.Identifier, cols)),
        pk=sql.SQL(", ").join(map(sql.Identifier, pk)),
        sets=sql.SQL(", ").join(set_clause),
    )
    return conn.execute(query).rowcount


def load_gold(spark: SparkSession, settings: Settings) -> dict[str, int]:
    apply_schema(settings)
    props = {"user": settings.pg_user, "password": settings.pg_password, "driver": "org.postgresql.Driver",
             "batchsize": "10000"}
    for table in GOLD_TABLES:
        read_gold(spark, settings, table).write.jdbc(settings.jdbc_url, f"staging.{table}", mode="overwrite",
                                                     properties=props)
    counts = {}
    with connect(settings) as conn, conn.transaction():
        for table in GOLD_TABLES:  # dimensions are listed before the fact
            counts[table] = upsert(conn, table)
    log.info("Warehouse upsert: %s", counts)
    return counts


def record_dq(settings: Settings, report: dict) -> None:
    rows = [
        (report["batch_id"], dataset, r["rule"], r["severity"], r["description"], r["failed_rows"],
         info["total_rows"], r["failed_rows"] / info["total_rows"] if info["total_rows"] else 0.0,
         report["passed"], datetime.fromisoformat(report["checked_at"]))
        for dataset, info in report["datasets"].items() if "rules" in info
        for r in info["rules"]
    ]
    with connect(settings) as conn, conn.cursor() as cur:
        cur.executemany(
            """
            INSERT INTO audit.dq_results (batch_id, dataset, rule, severity, description, failed_rows, total_rows,
                                          failure_rate, batch_passed, checked_at)
            VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
            ON CONFLICT (batch_id, dataset, rule) DO UPDATE SET
              failed_rows = EXCLUDED.failed_rows, total_rows = EXCLUDED.total_rows,
              failure_rate = EXCLUDED.failure_rate, batch_passed = EXCLUDED.batch_passed,
              checked_at = EXCLUDED.checked_at
            """,
            rows,
        )


@contextmanager
def track_stage(settings: Settings, batch_id: str, stage: str) -> Iterator[dict]:
    """Record a stage in audit.pipeline_runs. The caller fills the yielded dict with row counts."""
    with connect(settings) as conn:
        run_id = conn.execute(
            "INSERT INTO audit.pipeline_runs (batch_id, stage, status) VALUES (%s, %s, 'RUNNING') RETURNING run_id",
            (batch_id, stage),
        ).fetchone()[0]
    counts: dict = {}
    try:
        yield counts
    except BaseException as exc:
        _finish(settings, run_id, "FAILED", counts, f"{type(exc).__name__}: {exc}"[:2000])
        raise
    _finish(settings, run_id, "SUCCESS", counts, None)


def _finish(settings: Settings, run_id: int, status: str, counts: dict, message: str | None) -> None:
    with connect(settings) as conn:
        conn.execute(
            "UPDATE audit.pipeline_runs SET status = %s, finished_at = now(), row_counts = %s, message = %s "
            "WHERE run_id = %s",
            (status, json.dumps(counts), message, run_id),
        )
