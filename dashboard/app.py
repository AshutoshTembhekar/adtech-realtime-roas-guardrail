from __future__ import annotations

import pandas as pd
import psycopg
import streamlit as st

POSTGRES_DSN = "postgresql://adtech:adtech_dev_password@localhost:5433/roas_guardrail"

st.set_page_config(page_title="Ad-Tech Real-Time ROAS & IVT Guardrail", layout="wide")
st.title("Real-Time Ad-Tech ROAS Pacing & Click-Fraud Guardrail")
st.caption("Kafka (KRaft) → Stateful Python Stream Processor → PostgreSQL Idempotent Sink")


@st.fragment(run_every=3)
def render_live_console() -> None:
    try:
        with psycopg.connect(POSTGRES_DSN) as conn:
            metrics_df = pd.read_sql(
                """
                SELECT window_start, campaign_id, raw_clicks, ivt_clicks,
                       raw_spend_usd, clean_spend_usd, ivt_savings_usd,
                       conversions, conversion_value_usd, clean_roas, pacing_ratio, action
                FROM campaign_window_metrics
                ORDER BY window_start DESC, campaign_id ASC
                LIMIT 30;
                """,
                conn,
            )
            alerts_df = pd.read_sql(
                """
                SELECT detected_at, campaign_id, ip_hash, clicks_in_1m, z_score, action
                FROM ivt_fraud_alerts
                ORDER BY detected_at DESC
                LIMIT 15;
                """,
                conn,
            )
    except Exception as exc:
        st.warning(f"Waiting for PostgreSQL tables from stream processor... ({exc})")
        return

    if metrics_df.empty:
        st.info("Connected to PostgreSQL. Waiting for stream windows to populate...")
        return

    c1, c2, c3, c4 = st.columns(4)
    c1.metric("Raw Spend ($)", f"${metrics_df['raw_spend_usd'].sum():,.2f}")
    c2.metric("Clean Spend ($)", f"${metrics_df['clean_spend_usd'].sum():,.2f}")
    c3.metric("IVT Budget Saved ($)", f"${metrics_df['ivt_savings_usd'].sum():,.2f}")
    c4.metric("IVT Signatures Blocked", int(len(alerts_df)))

    st.subheader("5-Minute Campaign ROAS & Budget Pacing Decisions")
    st.dataframe(metrics_df, use_container_width=True, hide_index=True)

    st.subheader("Live Click-Fraud (IVT) IP Exclusion Stream")
    st.dataframe(alerts_df, use_container_width=True, hide_index=True)


render_live_console()