"""Fraud insights dashboard. Reads only the mart.* views in the warehouse.

    streamlit run dashboard/app.py
"""

from __future__ import annotations

import os
import sys
from decimal import Decimal
from pathlib import Path

import pandas as pd
import plotly.express as px
import psycopg
import streamlit as st

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))
from finpipe.config import get_settings  # noqa: E402

st.set_page_config(page_title="Fraud insights", layout="wide")
REFRESH = os.getenv("DASHBOARD_CACHE_TTL", "5m")
FRAUD, FLAGGED, NEUTRAL = "#c0392b", "#e67e22", "#2c7fb8"


@st.cache_data(ttl=REFRESH)
def query(sql: str) -> pd.DataFrame:
    with psycopg.connect(get_settings().pg_conninfo, options="-c timezone=UTC") as conn:
        cur = conn.execute(sql)
        cols = [d.name for d in cur.description]
        return pd.DataFrame(cur.fetchall(), columns=cols)


def as_float(df: pd.DataFrame) -> pd.DataFrame:
    # NUMERIC columns arrive as Decimal; charts want floats.
    for c in df.columns:
        if df[c].map(lambda v: isinstance(v, Decimal)).any():
            df[c] = df[c].astype(float)
    return df


try:
    kpi = as_float(query("SELECT * FROM mart.v_fraud_kpis")).iloc[0]
except psycopg.Error as exc:
    st.error(f"Cannot reach the warehouse: {exc}. Run the pipeline first (python -m finpipe.cli run).")
    st.stop()

st.title("Card fraud insights")
st.caption(
    f"Amounts in USD. {kpi.alert_rate:.2%} of transactions flagged; confirmed fraud losses "
    f"${kpi.confirmed_fraud_usd:,.0f} (from the chargeback feed)."
)

c = st.columns(6)
c[0].metric("Transactions", f"{int(kpi.transactions):,}")
c[1].metric("Volume", f"${kpi.volume_usd:,.0f}")
c[2].metric("Flagged by rules", f"{int(kpi.flagged):,}", help=f"{kpi.alert_rate:.2%} of transactions")
c[3].metric("Confirmed fraud", f"{int(kpi.confirmed_fraud):,}", help=f"${kpi.confirmed_fraud_usd:,.0f} lost")
c[4].metric("Precision", f"{kpi.precision:.1%}", help="Share of flagged transactions that were confirmed fraud")
c[5].metric("Recall", f"{kpi.recall:.1%}", help="Share of confirmed fraud the rules flagged")

overview, patterns, rules, alerts, quality = st.tabs(
    ["Overview", "Where and when", "Rule performance", "Alert queue", "Data quality"]
)

with overview:
    daily = as_float(query("SELECT * FROM mart.v_daily_fraud ORDER BY full_date"))
    left, right = st.columns(2)
    left.plotly_chart(
        px.line(daily, x="full_date", y=["flagged", "confirmed_fraud"], title="Flagged vs confirmed fraud per day",
                labels={"value": "transactions", "full_date": "", "variable": ""},
                color_discrete_map={"flagged": FLAGGED, "confirmed_fraud": FRAUD}),
    )
    right.plotly_chart(
        px.bar(daily, x="full_date", y="confirmed_fraud_usd", title="Confirmed fraud losses per day (USD)",
               labels={"confirmed_fraud_usd": "USD", "full_date": ""}, color_discrete_sequence=[FRAUD]),
    )
    cat = as_float(query("SELECT * FROM mart.v_fraud_by_category ORDER BY fraud_rate DESC"))
    st.plotly_chart(
        px.bar(cat, x="merchant_category", y="fraud_rate", color="is_high_risk_mcc",
               title="Fraud rate by merchant category", labels={"fraud_rate": "fraud rate", "merchant_category": ""},
               color_discrete_map={True: FRAUD, False: NEUTRAL}),
    )

with patterns:
    left, right = st.columns(2)
    country = as_float(query("SELECT * FROM mart.v_fraud_by_country ORDER BY confirmed_fraud_usd DESC NULLS LAST"))
    left.plotly_chart(
        px.bar(country, x="country_name", y="confirmed_fraud_usd", hover_data=["transactions", "fraud_rate"],
               title="Confirmed fraud losses by transaction country (USD)",
               labels={"confirmed_fraud_usd": "USD", "country_name": ""}, color_discrete_sequence=[FRAUD]),
    )
    heat = as_float(query("SELECT * FROM mart.v_fraud_by_channel_hour"))
    pivot = heat.pivot_table(index="channel", columns="hour_of_day", values="confirmed_fraud", fill_value=0)
    right.plotly_chart(
        px.imshow(pivot, aspect="auto", color_continuous_scale="Reds", title="Confirmed fraud by channel and hour (UTC)",
                  labels={"x": "hour", "y": "", "color": "fraud"}),
    )

with rules:
    perf = as_float(query("SELECT * FROM mart.v_rule_performance ORDER BY hits DESC"))
    st.plotly_chart(
        px.scatter(perf, x="hits", y="precision", text="rule", size="confirmed_hits", log_x=True,
                   title="Each rule: alert volume against precision", color_discrete_sequence=[NEUTRAL])
        .update_traces(textposition="top center"),
    )
    st.dataframe(perf, hide_index=True)
    st.caption("Rules with high volume and low precision are the first candidates for tuning.")

with alerts:
    queue = as_float(query("SELECT * FROM mart.v_alert_queue ORDER BY fraud_score DESC, amount_usd DESC LIMIT 5000"))
    f1, f2 = st.columns(2)
    bands = f1.multiselect("Risk band", ["HIGH", "MEDIUM", "LOW"], default=["HIGH", "MEDIUM"])
    min_usd = f2.number_input("Minimum amount (USD)", min_value=0, value=0, step=100)
    view = queue[queue["risk_band"].isin(bands) & (queue["amount_usd"] >= min_usd)]
    st.dataframe(view, hide_index=True)
    st.download_button("Download alerts (CSV)", view.to_csv(index=False), "alerts.csv")

with quality:
    dq = as_float(query("SELECT * FROM mart.v_dq_latest ORDER BY failed_rows DESC, dataset, rule"))
    if dq.empty:
        st.info("No quality results yet.")
    else:
        st.write(f"Batch **{dq.batch_id.iloc[0]}**, gate {'passed' if dq.batch_passed.iloc[0] else 'FAILED'}.")
        st.dataframe(dq[["dataset", "rule", "severity", "failed_rows", "total_rows", "failure_rate", "description"]],
                     hide_index=True)
    runs = query("SELECT batch_id, stage, status, started_at, finished_at, message FROM audit.pipeline_runs "
                 "ORDER BY run_id DESC LIMIT 50")
    st.subheader("Recent pipeline runs")
    st.dataframe(runs, hide_index=True)
