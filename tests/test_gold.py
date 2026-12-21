from finpipe.gold import build_gold, fraud_rules, read_gold
from tests.conftest import tx, write_raw
from tests.pipeline_helpers import raw_to_silver


def run_gold(spark, settings, rows):
    write_raw(settings, "20261101T000000Z", rows)
    raw_to_silver(spark, settings, "20261101T000000Z")
    build_gold(spark, settings)
    return {r["transaction_id"]: r.asDict() for r in read_gold(spark, settings, "fact_transaction").collect()}


def test_card_testing_burst_is_flagged(spark, settings):
    burst = [tx(transaction_id=f"B{i}", transaction_ts=f"2026-11-01T10:0{i}:00Z", amount="10.00", channel="ONLINE",
                device_id="DX") for i in range(6)]
    fact = run_gold(spark, settings, burst)
    assert fact["B0"]["txn_count_1h"] == 1 and fact["B5"]["txn_count_1h"] == 6
    assert fact["B5"]["is_flagged"] and "micro_amount_burst" in fact["B5"]["triggered_rules"]
    assert not fact["B0"]["is_flagged"]  # features look backwards only, like real-time scoring would


def test_impossible_travel_and_night_rules(spark, settings):
    rows = [
        tx(transaction_id="HOME", transaction_ts="2026-11-01T01:00:00Z", amount="100"),
        tx(transaction_id="AWAY", transaction_ts="2026-11-01T01:40:00Z", amount="5000", currency="USD",
           country_code="RU", city="Moscow"),
        tx(transaction_id="CASINO", transaction_ts="2026-11-01T22:00:00Z", merchant_id="M2", amount="300",
           currency="AED", country_code="AE", city="Dubai"),
    ]
    fact = run_gold(spark, settings, rows)
    away = fact["AWAY"]
    assert away["country_changed_fast"] and away["is_foreign"] and away["is_night"]
    assert set(away["triggered_rules"].split(",")) == {"impossible_travel", "foreign_high_value", "night_high_value"}
    assert away["fraud_score"] == 70 and away["risk_band"] == "HIGH" and away["is_flagged"]
    assert fact["HOME"]["fraud_score"] == 0 and fact["HOME"]["triggered_rules"] is None
    assert fact["CASINO"]["is_high_risk_mcc"] and not fact["CASINO"]["is_night"]


def test_star_schema_keys_and_labels(spark, settings):
    fact = run_gold(spark, settings, [tx(transaction_id="T1"), tx(transaction_id="T2")])
    dims = {name: read_gold(spark, settings, name) for name in
            ["dim_customer", "dim_account", "dim_merchant", "dim_location", "dim_date"]}
    assert dims["dim_customer"].where("customer_key = -1").count() == 1  # unknown member
    assert dims["dim_date"].count() == 1
    t1 = fact["T1"]
    for key, dim in [("customer_key", "dim_customer"), ("account_key", "dim_account"),
                     ("merchant_key", "dim_merchant"), ("location_key", "dim_location")]:
        assert dims[dim].where(f"{key} = {t1[key]}").count() == 1
    assert t1["is_confirmed_fraud"] and t1["fraud_type"] == "card_testing"
    assert not fact["T2"]["is_confirmed_fraud"]


def test_rule_points_are_positive_and_named_uniquely():
    rules = fraud_rules()
    assert len({r.name for r in rules}) == len(rules)
    assert all(0 < r.points <= 100 for r in rules)
