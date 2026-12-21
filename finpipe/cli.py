"""Command line entry point.

    python -m finpipe.cli generate                 # synthetic source extracts
    python -m finpipe.cli run                      # every stage, new batch id
    python -m finpipe.cli ingest   --batch-id B    # one stage at a time (used by Airflow)
    python -m finpipe.cli validate --batch-id B
    python -m finpipe.cli bronze   --batch-id B
    python -m finpipe.cli silver   --batch-id B
    python -m finpipe.cli gold     --batch-id B
    python -m finpipe.cli load     --batch-id B
"""

from __future__ import annotations

import argparse
import logging
import sys
from pathlib import Path

from finpipe import bronze, gold, ingest, quality, silver, warehouse
from finpipe.config import Settings, get_settings
from finpipe.generate import generate

log = logging.getLogger("finpipe")
STAGES = ("ingest", "validate", "bronze", "silver", "gold", "load")


def _spark(settings: Settings):
    from finpipe.spark import build_spark

    return build_spark(settings)


def _validate(spark, settings: Settings, batch_id: str):
    try:
        report, annotated = quality.validate_batch(spark, settings, batch_id)
    except quality.QualityGateError as exc:
        if hasattr(exc, "report"):
            warehouse.record_dq(settings, exc.report)
        raise
    warehouse.record_dq(settings, report)
    return report, annotated


def run_stage(stage: str, settings: Settings, batch_id: str, spark=None, annotated=None):
    """Run one stage inside an audit record. Returns the stage's output (if any)."""
    with warehouse.track_stage(settings, batch_id, stage) as counts:
        if stage == "ingest":
            counts.update({k: 1 for k in ingest.land_raw(settings, batch_id)})
            return None
        spark = spark or _spark(settings)
        if stage == "validate":
            report, annotated = _validate(spark, settings, batch_id)
            counts.update({d: i["total_rows"] for d, i in report["datasets"].items()})
            return annotated
        if stage == "bronze":
            if annotated is None:  # running on its own: re-apply the gate
                _, annotated = _validate(spark, settings, batch_id)
            counts.update(bronze.write_bronze(settings, batch_id, annotated))
        elif stage == "silver":
            counts.update(silver.build_silver(spark, settings))
        elif stage == "gold":
            counts.update(gold.build_gold(spark, settings))
        elif stage == "load":
            counts.update(warehouse.load_gold(spark, settings))
        log.info("%s done: %s", stage, counts)
        return None


def run_all(settings: Settings, batch_id: str | None = None) -> str:
    batch_id = batch_id or ingest.new_batch_id()
    warehouse.apply_schema(settings)
    run_stage("ingest", settings, batch_id)
    spark = _spark(settings)
    annotated = run_stage("validate", settings, batch_id, spark)
    run_stage("bronze", settings, batch_id, spark, annotated)
    for stage in ("silver", "gold", "load"):
        run_stage(stage, settings, batch_id, spark)
    log.info("Batch %s loaded", batch_id)
    return batch_id


def main(argv: list[str] | None = None) -> int:
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s: %(message)s")
    p = argparse.ArgumentParser(prog="finpipe", description="Financial transactions data platform")
    sub = p.add_subparsers(dest="command", required=True)

    g = sub.add_parser("generate", help="write synthetic source extracts")
    g.add_argument("--out", type=Path, default=None, help="defaults to SOURCE_DIR")
    g.add_argument("--transactions", type=int, default=100_000)
    g.add_argument("--customers", type=int, default=2_000)
    g.add_argument("--seed", type=int, default=42)

    r = sub.add_parser("run", help="run every stage for a new batch")
    r.add_argument("--batch-id")
    sub.add_parser("init-warehouse", help="create or update warehouse schemas, tables and views")
    for stage in STAGES:
        s = sub.add_parser(stage, help=f"run the {stage} stage")
        s.add_argument("--batch-id", required=True)

    args = p.parse_args(argv)
    settings = get_settings()
    try:
        if args.command == "generate":
            counts = generate(args.out or settings.source_dir, args.transactions, args.customers, seed=args.seed)
            log.info("Generated %s", counts)
        elif args.command == "init-warehouse":
            warehouse.apply_schema(settings)
        elif args.command == "run":
            run_all(settings, args.batch_id)
        else:
            warehouse.apply_schema(settings)
            run_stage(args.command, settings, args.batch_id)
    except quality.QualityGateError as exc:
        log.error("%s", exc)
        return 2
    return 0


if __name__ == "__main__":
    sys.exit(main())
