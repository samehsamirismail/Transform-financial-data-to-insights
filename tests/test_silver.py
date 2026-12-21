from decimal import Decimal

from finpipe.silver import read_silver
from tests.conftest import tx, write_raw
from tests.pipeline_helpers import raw_to_silver


def test_silver_standardizes_and_dedupes(spark, settings):
    rows = [
        tx(transaction_id="T1", amount="1,000.00", currency=" sar", channel="E-Commerce",
           transaction_ts="01/11/2026 09:30:00", transaction_type="purchase", city="riyadh", device_id="D1"),
        tx(transaction_id="T1", amount="1,000.00", currency=" sar", channel="E-Commerce",
           transaction_ts="01/11/2026 09:30:00", transaction_type="purchase", city="riyadh", device_id="D1"),
        tx(transaction_id="T2", amount="50", currency="USD", channel="app", transaction_type="REFUND"),
        tx(transaction_id="T3", amount="abc"),  # rejected by the gate, must not reach silver
    ]
    write_raw(settings, "20261101T000000Z", rows)
    counts = raw_to_silver(spark, settings, "20261101T000000Z")
    assert counts["transactions"] == 2

    got = {r["transaction_id"]: r.asDict() for r in read_silver(spark, settings, "transactions").collect()}
    t1 = got["T1"]
    assert t1["amount"] == Decimal("1000.00") and t1["currency"] == "SAR" and t1["channel"] == "ONLINE"
    assert t1["transaction_type"] == "PURCHASE" and t1["city"] == "Riyadh" and t1["customer_id"] == "C1"
    assert t1["transaction_ts"].isoformat().startswith("2026-11-01T09:30")
    assert t1["amount_usd"] == Decimal("266.67")
    t2 = got["T2"]
    assert t2["channel"] == "MOBILE" and t2["signed_amount_usd"] == Decimal("-50.00")
    assert t2["device_id"] is None or t2["device_id"] == ""


def test_silver_minimizes_personal_data(spark, settings):
    write_raw(settings, "20261101T000000Z", [tx()])
    raw_to_silver(spark, settings, "20261101T000000Z")
    c = read_silver(spark, settings, "customers").first().asDict()
    assert c["email_masked"] == "s***@example.com"
    assert c["age_band"] in {"25-34", "35-44"}
    assert "date_of_birth" not in c and "email" not in c


def test_fx_falls_back_to_latest_rate(spark, settings):
    write_raw(settings, "20261101T000000Z", [tx(transaction_ts="2026-11-03T10:00:00Z", amount="375", currency="SAR")])
    raw_to_silver(spark, settings, "20261101T000000Z")
    row = read_silver(spark, settings, "transactions").first()
    assert row["amount_usd"] == Decimal("100.00")
