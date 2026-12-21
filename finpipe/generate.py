"""Synthetic source data for the platform.

Produces the six extracts a core banking / card system would hand over, with
the problems real feeds have, so the quality gate and the silver layer have
something to do:

* mixed timestamp formats, amounts with thousand separators, inconsistent
  casing and channel names (fixable, so they pass the gate);
* nulls, unparseable values, unknown currencies and merchants, future dates
  (not fixable, so they are rejected);
* exact duplicate rows (removed in silver).

Fraud is injected as known patterns (card testing, account takeover,
impossible travel, high-risk merchant at night). Most of it is later "reported"
in fraud_labels.csv, the way chargebacks arrive days after the transaction.

No real people or companies are used. Everything is random with a fixed seed.
"""

from __future__ import annotations

import argparse
import csv
import math
import random
from dataclasses import dataclass
from datetime import date, datetime, timedelta, timezone
from pathlib import Path

COUNTRIES = {  # code: (weight, currency, cities)
    "SA": (50, "SAR", ["Riyadh", "Jeddah", "Dammam", "Makkah", "Madinah"]),
    "AE": (15, "AED", ["Dubai", "Abu Dhabi", "Sharjah"]),
    "EG": (10, "EGP", ["Cairo", "Alexandria", "Giza"]),
    "GB": (10, "GBP", ["London", "Manchester", "Birmingham"]),
    "US": (15, "USD", ["New York", "Chicago", "Austin", "Seattle"]),
}
FAR_COUNTRIES = {"NG": "Lagos", "RU": "Moscow", "BR": "Sao Paulo", "VN": "Hanoi", "RO": "Bucharest"}

# mcc: (category, weight, typical amount multiplier)
MCCS = {
    "5411": ("Grocery", 25, 0.8),
    "5812": ("Restaurants", 18, 0.6),
    "5541": ("Fuel", 10, 0.7),
    "5311": ("Department Stores", 8, 1.5),
    "5732": ("Electronics", 5, 4.0),
    "4511": ("Airlines", 3, 8.0),
    "7011": ("Hotels", 3, 5.0),
    "5999": ("Miscellaneous Retail", 10, 1.0),
    "5815": ("Digital Goods", 8, 0.3),
    "6011": ("ATM Cash", 6, 2.0),
    "4829": ("Money Transfer", 2, 6.0),
    "7995": ("Gambling", 1, 3.0),
    "6051": ("Crypto and Quasi Cash", 1, 5.0),
}
HIGH_RISK_MCCS = {"4829", "7995", "6051"}

FX_BASE = {"USD": 1.0, "SAR": 1 / 3.75, "AED": 1 / 3.6725, "EGP": 0.0205, "GBP": 1.27, "EUR": 1.08}
CHANNEL_SPELLINGS = {
    "POS": ["POS", "pos", "card_present", "In-Store"],
    "ONLINE": ["ONLINE", "online", "ecom", "E-Commerce", "web "],
    "ATM": ["ATM", "atm"],
    "MOBILE": ["MOBILE", "mobile", "app"],
}
TS_FORMATS = ["%Y-%m-%dT%H:%M:%SZ", "%Y-%m-%d %H:%M:%S", "%d/%m/%Y %H:%M:%S", "epoch"]
FIRST = ["Omar", "Sara", "Ali", "Noura", "Fahad", "Layla", "Khalid", "Maha", "John", "Emma", "Ahmed", "Huda",
         "Yousef", "Reem", "David", "Mona", "Faisal", "Dana", "Hassan", "Lina"]
LAST = ["Alharbi", "Alqahtani", "Hassan", "Smith", "Brown", "Ibrahim", "Saleh", "Khan", "Mansour", "Fares",
        "Nasser", "Taylor", "Youssef", "Haddad", "Aziz"]
WORDS = ["Golden", "Palm", "Desert", "Royal", "City", "Blue", "Star", "Prime", "Oasis", "Falcon", "Green",
         "Metro", "Pearl", "Summit", "Crescent", "Harbor"]
NOUNS = {"Grocery": "Market", "Restaurants": "Grill", "Fuel": "Fuel", "Department Stores": "Store",
         "Electronics": "Electronics", "Airlines": "Air", "Hotels": "Hotel", "Miscellaneous Retail": "Shop",
         "Digital Goods": "Digital", "ATM Cash": "ATM", "Money Transfer": "Remit", "Gambling": "Casino",
         "Crypto and Quasi Cash": "Crypto"}


@dataclass
class Customer:
    customer_id: str
    country: str
    city: str
    currency: str
    typical_usd: float
    accounts: list[str]
    devices: list[str]


def _pick_country(rng: random.Random) -> str:
    codes = list(COUNTRIES)
    return rng.choices(codes, weights=[COUNTRIES[c][0] for c in codes])[0]


def _fmt_ts(ts: datetime, rng: random.Random) -> str:
    fmt = rng.choices(TS_FORMATS, weights=[70, 15, 10, 5])[0]
    return str(int(ts.timestamp())) if fmt == "epoch" else ts.strftime(fmt)


def _fmt_amount(amount: float, rng: random.Random) -> str:
    return f"{amount:,.2f}" if amount >= 1000 and rng.random() < 0.5 else f"{amount:.2f}"


def generate(out_dir: Path, n_transactions: int = 100_000, n_customers: int = 2_000, n_merchants: int = 400,
             days: int = 60, end_date: date | None = None, seed: int = 42) -> dict[str, int]:
    """Write the source extracts to ``out_dir`` and return row counts per file."""
    rng = random.Random(seed)
    out_dir.mkdir(parents=True, exist_ok=True)
    end_date = end_date or date(2026, 11, 30)
    start = datetime(end_date.year, end_date.month, end_date.day, tzinfo=timezone.utc) - timedelta(days=days - 1)
    end = start + timedelta(days=days)

    # Reference data -----------------------------------------------------------
    customers: list[Customer] = []
    customer_rows, account_rows = [], []
    for i in range(1, n_customers + 1):
        cid = f"C{i:06d}"
        country = _pick_country(rng)
        _, currency, cities = COUNTRIES[country]
        segment = rng.choices(["RETAIL", "PREMIUM", "BUSINESS"], weights=[75, 18, 7])[0]
        typical = rng.lognormvariate(math.log({"RETAIL": 40, "PREMIUM": 120, "BUSINESS": 250}[segment]), 0.5)
        accounts = [f"A{i:06d}{k}" for k in range(rng.choice([1, 1, 1, 2]))]
        devices = [f"D{rng.getrandbits(40):010x}" for _ in range(rng.choice([1, 2]))]
        c = Customer(cid, country, rng.choice(cities), currency, typical, accounts, devices)
        customers.append(c)
        first, last = rng.choice(FIRST), rng.choice(LAST)
        created = start - timedelta(days=rng.randint(30, 3000))
        customer_rows.append({
            "customer_id": cid, "first_name": first, "last_name": last,
            "email": f"{first.lower()}.{last.lower()}{i}@example.com",
            "date_of_birth": (date(1950, 1, 1) + timedelta(days=rng.randint(0, 18000))).isoformat(),
            "country_code": country, "city": c.city, "segment": segment,
            "kyc_risk_rating": rng.choices(["LOW", "MEDIUM", "HIGH"], weights=[80, 17, 3])[0],
            "created_at": created.strftime("%Y-%m-%d %H:%M:%S"),
        })
        for acc in accounts:
            account_rows.append({
                "account_id": acc, "customer_id": cid,
                "account_type": rng.choices(["DEBIT_CARD", "CREDIT_CARD", "PREPAID_CARD"], weights=[60, 35, 5])[0],
                "status": rng.choices(["ACTIVE", "DORMANT", "CLOSED"], weights=[94, 4, 2])[0],
                "opened_at": (created + timedelta(days=rng.randint(0, 60))).strftime("%Y-%m-%d"),
            })

    merchants = []
    mcc_codes = list(MCCS)
    for i in range(1, n_merchants + 1):
        mcc = rng.choices(mcc_codes, weights=[MCCS[m][1] for m in mcc_codes])[0]
        category = MCCS[mcc][0]
        country = _pick_country(rng) if mcc not in HIGH_RISK_MCCS else rng.choice(list(COUNTRIES))
        merchants.append({
            "merchant_id": f"M{i:05d}", "merchant_name": f"{rng.choice(WORDS)} {NOUNS[category]} {i}",
            "mcc": mcc, "category": category, "country_code": country,
            "city": rng.choice(COUNTRIES[country][2]),
        })
    by_country: dict[str, list[dict]] = {}
    for m in merchants:
        by_country.setdefault(m["country_code"], []).append(m)
    risky = [m for m in merchants if m["mcc"] in HIGH_RISK_MCCS]
    digital = [m for m in merchants if m["mcc"] == "5815"] or merchants

    fx_rows = []
    for d in range(days):
        day = (start + timedelta(days=d)).date().isoformat()
        for ccy, base in FX_BASE.items():
            drift = 1.0 if ccy in {"USD", "SAR", "AED"} else 1 + rng.uniform(-0.01, 0.01)  # pegged vs floating
            fx_rows.append({"rate_date": day, "currency": ccy, "rate_to_usd": f"{base * drift:.6f}"})

    # Transactions ---------------------------------------------------------------
    txns: list[dict] = []
    labels: list[dict] = []
    seq = 0

    def add(c: Customer, account: str, merchant: dict, ts: datetime, usd: float, channel: str, device: str,
            country: str, city: str, ttype: str = "PURCHASE", fraud_type: str | None = None) -> None:
        nonlocal seq
        seq += 1
        currency = COUNTRIES.get(country, (0, "USD"))[1]
        local_amount = max(usd / FX_BASE[currency], 0.5)
        tx_id = f"T{seq:09d}"
        txns.append({
            "transaction_id": tx_id, "account_id": account, "merchant_id": merchant["merchant_id"],
            "transaction_ts": _fmt_ts(ts, rng), "amount": _fmt_amount(round(local_amount, 2), rng),
            "currency": rng.choice([currency, currency.lower(), f" {currency}"]) if rng.random() < 0.1 else currency,
            "transaction_type": ttype if rng.random() > 0.05 else ttype.lower(),
            "channel": rng.choice(CHANNEL_SPELLINGS[channel]),
            "country_code": country, "city": city, "device_id": device if channel in {"ONLINE", "MOBILE"} else "",
            "status": "APPROVED" if fraud_type or rng.random() > 0.03 else "DECLINED",
        })
        if fraud_type and rng.random() < 0.85:  # not every fraud gets reported
            labels.append({"transaction_id": tx_id, "fraud_type": fraud_type,
                           "reported_at": (ts + timedelta(days=rng.randint(1, 30))).strftime("%Y-%m-%d %H:%M:%S")})

    def normal_ts() -> datetime:
        day = start + timedelta(days=rng.randrange(days))
        hour = min(23, max(0, int(rng.gauss(14, 4))))
        return day + timedelta(hours=hour, minutes=rng.randrange(60), seconds=rng.randrange(60))

    n_fraud_events = max(4, int(n_transactions * 0.003))
    n_normal = n_transactions - n_fraud_events * 6
    for _ in range(n_normal):
        c = rng.choice(customers)
        travelling = rng.random() < 0.04
        country = rng.choice(list(COUNTRIES)) if travelling else c.country
        pool = by_country.get(country) or merchants
        m = rng.choice(pool)
        channel = "ATM" if m["mcc"] == "6011" else rng.choices(["POS", "ONLINE", "MOBILE"], weights=[60, 25, 15])[0]
        usd = rng.lognormvariate(math.log(c.typical_usd * MCCS[m["mcc"]][2]), 0.6)
        ttype = "WITHDRAWAL" if channel == "ATM" else ("REFUND" if rng.random() < 0.02 else "PURCHASE")
        add(c, rng.choice(c.accounts), m, normal_ts(), usd, channel, rng.choice(c.devices), country,
            m["city"] if travelling else c.city, ttype)

    for _ in range(n_fraud_events):
        c = rng.choice(customers)
        acc = rng.choice(c.accounts)
        t0 = normal_ts()
        pattern = rng.choice(["card_testing", "account_takeover", "impossible_travel", "high_risk_night"])
        if pattern == "card_testing":
            dev = f"D{rng.getrandbits(40):010x}"
            for k in range(rng.randint(8, 14)):
                add(c, acc, rng.choice(digital), t0 + timedelta(minutes=k * rng.uniform(0.5, 2.5)),
                    rng.uniform(1, 5), "ONLINE", dev, c.country, c.city, fraud_type=pattern)
        elif pattern == "account_takeover":
            far, city = rng.choice(list(FAR_COUNTRIES.items()))
            night = t0.replace(hour=rng.randint(0, 4))
            dev = f"D{rng.getrandbits(40):010x}"
            for k in range(rng.randint(1, 3)):
                add(c, acc, rng.choice(merchants), night + timedelta(minutes=k * 7),
                    c.typical_usd * rng.uniform(15, 40), "ONLINE", dev, far, city, fraud_type=pattern)
        elif pattern == "impossible_travel":
            home = rng.choice(by_country.get(c.country) or merchants)
            add(c, acc, home, t0, c.typical_usd, "POS", c.devices[0], c.country, c.city)
            far, city = rng.choice(list(FAR_COUNTRIES.items()))
            add(c, acc, rng.choice(merchants), t0 + timedelta(minutes=rng.randint(20, 90)),
                c.typical_usd * rng.uniform(5, 12), "POS", "", far, city, fraud_type=pattern)
        else:
            night = t0.replace(hour=rng.randint(0, 4))
            add(c, acc, rng.choice(risky or merchants), night, c.typical_usd * rng.uniform(10, 25),
                "ONLINE", rng.choice(c.devices), c.country, c.city, fraud_type=pattern)

    # Dirty data: about 2% of rows broken, 1% exact duplicates -------------------
    broken = rng.sample(range(len(txns)), k=int(len(txns) * 0.02))
    fraud_ids = {lb["transaction_id"] for lb in labels}
    for idx in broken:
        row = txns[idx]
        if row["transaction_id"] in fraud_ids:
            continue
        problem = rng.choice(["null_account", "bad_amount", "bad_currency", "bad_ts", "future_ts", "unknown_merchant",
                              "null_id", "huge_amount"])
        if problem == "null_account":
            row["account_id"] = ""
        elif problem == "bad_amount":
            row["amount"] = rng.choice(["N/A", "12..5", "abc"])
        elif problem == "bad_currency":
            row["currency"] = rng.choice(["XXX", "SR", "$"])
        elif problem == "bad_ts":
            row["transaction_ts"] = rng.choice(["31/02/2026 25:61:00", "yesterday", "2026-13-01 10:00:00"])
        elif problem == "future_ts":
            row["transaction_ts"] = (end + timedelta(days=rng.randint(30, 400))).strftime("%Y-%m-%dT%H:%M:%SZ")
        elif problem == "unknown_merchant":
            row["merchant_id"] = f"M9{rng.randint(1000, 9999)}"
        elif problem == "null_id":
            row["transaction_id"] = ""
        else:
            row["amount"] = "25000000.00"
    txns.extend(dict(txns[i]) for i in rng.sample(range(len(txns)), k=int(len(txns) * 0.01)))
    rng.shuffle(txns)

    files = {
        "transactions": txns, "customers": customer_rows, "accounts": account_rows,
        "merchants": merchants, "fx_rates": fx_rows, "fraud_labels": labels,
    }
    for name, rows in files.items():
        with open(out_dir / f"{name}.csv", "w", newline="", encoding="utf-8") as fh:
            writer = csv.DictWriter(fh, fieldnames=list(rows[0]))
            writer.writeheader()
            writer.writerows(rows)
    return {name: len(rows) for name, rows in files.items()}


def main() -> None:
    p = argparse.ArgumentParser(description="Generate synthetic source extracts.")
    p.add_argument("--out", type=Path, default=Path("data/source"))
    p.add_argument("--transactions", type=int, default=100_000)
    p.add_argument("--customers", type=int, default=2_000)
    p.add_argument("--merchants", type=int, default=400)
    p.add_argument("--days", type=int, default=60)
    p.add_argument("--seed", type=int, default=42)
    a = p.parse_args()
    counts = generate(a.out, a.transactions, a.customers, a.merchants, a.days, seed=a.seed)
    for name, n in counts.items():
        print(f"{name:>14}: {n:>8,} rows")


if __name__ == "__main__":
    main()
