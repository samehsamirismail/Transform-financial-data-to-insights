import csv

from finpipe.config import DATASETS
from finpipe.generate import generate


def read(path):
    with open(path, newline="") as fh:
        return list(csv.DictReader(fh))


def test_generate_is_deterministic_and_complete(tmp_path):
    a = generate(tmp_path / "a", n_transactions=3000, n_customers=200, n_merchants=50, days=20, seed=7)
    b = generate(tmp_path / "b", n_transactions=3000, n_customers=200, n_merchants=50, days=20, seed=7)
    assert a == b
    assert set(a) == set(DATASETS)
    for name in DATASETS:
        assert (tmp_path / "a" / f"{name}.csv").read_bytes() == (tmp_path / "b" / f"{name}.csv").read_bytes()


def test_generate_injects_fraud_and_dirty_rows(tmp_path):
    generate(tmp_path, n_transactions=5000, n_customers=300, n_merchants=60, days=20, seed=1)
    txns = read(tmp_path / "transactions.csv")
    labels = read(tmp_path / "fraud_labels.csv")
    ids = [t["transaction_id"] for t in txns]
    assert labels and {lb["transaction_id"] for lb in labels} <= set(ids)
    assert len(ids) > len(set(ids))  # duplicates present
    assert any(t["amount"] in {"N/A", "12..5", "abc"} for t in txns)
    assert any(t["transaction_id"] == "" for t in txns)
