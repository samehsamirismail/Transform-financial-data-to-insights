from dataclasses import replace

import pytest

from finpipe.quality import QualityGateError, validate_batch
from tests.conftest import tx, write_raw

BATCH = "20261101T000000Z"


def failed_rules(annotated):
    return {r["transaction_id"]: sorted(r["dq_failed_rules"]) for r in annotated["transactions"].collect()}


def test_rules_flag_each_problem_once(spark, settings):
    rows = [
        tx(transaction_id="OK1"),
        tx(transaction_id="OK2", amount="1,250.50", currency=" sar", transaction_ts="01/11/2026 09:00:00",
           channel="E-Commerce", transaction_type="purchase"),
        tx(transaction_id="OK3", transaction_ts="1761991200"),  # epoch seconds
        tx(transaction_id="BAD_AMT", amount="N/A"),
        tx(transaction_id="BIG_AMT", amount="25000000.00"),
        tx(transaction_id="BAD_TS", transaction_ts="31/02/2026 25:61:00"),
        tx(transaction_id="FUTURE", transaction_ts="2099-01-01T00:00:00Z"),
        tx(transaction_id="BAD_CCY", currency="XXX"),
        tx(transaction_id="NO_ACC", account_id=""),
        tx(transaction_id="UNKNOWN_M", merchant_id="M999"),
        tx(transaction_id="BAD_TYPE", transaction_type="GIFT"),
        tx(transaction_id="DUP"),
        tx(transaction_id="DUP"),
    ]
    write_raw(settings, BATCH, rows)
    report, annotated = validate_batch(spark, replace(settings, dq_max_error_rate=1.0),
                                       BATCH)
    got = failed_rules(annotated)
    assert got["OK1"] == [] and got["OK2"] == [] and got["OK3"] == []
    assert got["BAD_AMT"] == ["amount_parseable"]
    assert got["BIG_AMT"] == ["amount_in_range"]
    assert got["BAD_TS"] == ["transaction_ts_parseable"]
    assert got["FUTURE"] == ["transaction_ts_not_future"]
    assert got["BAD_CCY"] == ["currency_known"]
    assert got["NO_ACC"] == ["account_id_not_null"]
    assert got["UNKNOWN_M"] == ["merchant_exists"]
    assert got["BAD_TYPE"] == ["transaction_type_valid"]
    assert got["DUP"] == ["transaction_id_unique"]

    passed = {r["transaction_id"]: r["dq_passed"] for r in annotated["transactions"].collect()}
    assert passed["DUP"] is True  # warn only
    assert passed["BAD_AMT"] is False
    tx_report = report["datasets"]["transactions"]
    assert tx_report["total_rows"] == 13 and tx_report["rejected_rows"] == 8


def test_gate_fails_when_reject_rate_too_high(spark, settings):
    write_raw(settings, BATCH, [tx(transaction_id="A"), tx(transaction_id="B", amount="oops")])
    with pytest.raises(QualityGateError, match="transactions: reject rate 50.00%") as info:
        validate_batch(spark, settings, BATCH)
    assert info.value.report["passed"] is False


def test_missing_column_is_fatal(spark, settings):
    row = tx()
    del row["currency"]
    write_raw(settings, BATCH, [row])
    with pytest.raises(QualityGateError, match="missing columns"):
        validate_batch(spark, settings, BATCH)


def test_reference_rules(spark, settings):
    accounts = [{"account_id": "A1", "customer_id": "C1", "account_type": "DEBIT_CARD", "status": "ACTIVE",
                 "opened_at": "2020-01-02"},
                {"account_id": "A2", "customer_id": "C404", "account_type": "DEBIT_CARD", "status": "ACTIVE",
                 "opened_at": "2020-01-02"}]
    write_raw(settings, BATCH, [tx()], accounts=accounts)
    lenient = replace(settings, dq_max_error_rate=1.0)
    _, annotated = validate_batch(spark, lenient, BATCH)
    rows = {r["account_id"]: r["dq_failed_rules"] for r in annotated["accounts"].collect()}
    assert rows == {"A1": [], "A2": ["customer_exists"]}
