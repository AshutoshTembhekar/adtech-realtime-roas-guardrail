from __future__ import annotations

import json
import signal
import time
from collections import defaultdict, deque
from datetime import datetime, timedelta, timezone
from typing import Any

import psycopg
from confluent_kafka import Consumer

from src.decision_engine import (
    CampaignPacingMetrics,
    ClickWindowMetrics,
    evaluate_campaign_roas_pacing,
    evaluate_click_fraud,
)

POSTGRES_DSN = "postgresql://adtech:adtech_dev_password@localhost:5433/roas_guardrail"

CAMPAIGN_CONFIGS = {
    "camp_brand_exact": {"target_roas": 3.0, "hourly_budget_usd": 120.0},
    "camp_generic_broad": {"target_roas": 2.2, "hourly_budget_usd": 150.0},
    "camp_competitor_phrase": {"target_roas": 2.5, "hourly_budget_usd": 100.0},
}

DDL_SQL = """
CREATE TABLE IF NOT EXISTS campaign_window_metrics (
    window_start TIMESTAMPTZ NOT NULL,
    campaign_id TEXT NOT NULL,
    raw_clicks INT NOT NULL DEFAULT 0,
    ivt_clicks INT NOT NULL DEFAULT 0,
    raw_spend_usd NUMERIC(12, 2) NOT NULL DEFAULT 0,
    clean_spend_usd NUMERIC(12, 2) NOT NULL DEFAULT 0,
    ivt_savings_usd NUMERIC(12, 2) NOT NULL DEFAULT 0,
    conversions INT NOT NULL DEFAULT 0,
    conversion_value_usd NUMERIC(12, 2) NOT NULL DEFAULT 0,
    clean_roas NUMERIC(8, 2) NOT NULL DEFAULT 0,
    pacing_ratio NUMERIC(8, 2) NOT NULL DEFAULT 0,
    action TEXT NOT NULL DEFAULT 'HOLD',
    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    PRIMARY KEY (window_start, campaign_id)
);

CREATE TABLE IF NOT EXISTS ivt_fraud_alerts (
    alert_id TEXT PRIMARY KEY,
    detected_at TIMESTAMPTZ NOT NULL,
    campaign_id TEXT NOT NULL,
    ip_hash TEXT NOT NULL,
    clicks_in_1m INT NOT NULL,
    z_score NUMERIC(8, 2) NOT NULL,
    action TEXT NOT NULL
);
"""


def _floor_window(ts: datetime, minutes: int = 5) -> datetime:
    floored_min = (ts.minute // minutes) * minutes
    return ts.replace(minute=floored_min, second=0, microsecond=0)


class RealTimeRoasConsumer:
    def __init__(self, bootstrap_servers: str = "localhost:9092", pg_dsn: str = POSTGRES_DSN) -> None:
        self.consumer = Consumer(
            {
                "bootstrap.servers": bootstrap_servers,
                "group.id": "roas-guardrail-processor-v1",
                "auto.offset.reset": "earliest",
                "enable.auto.commit": False,
            }
        )
        self.consumer.subscribe(["ad.clicks", "ad.conversions"])
        self.conn = psycopg.connect(pg_dsn, autocommit=True)
        with self.conn.cursor() as cur:
            cur.execute(DDL_SQL)

        # State stores: 1-min sliding click timestamps per (campaign_id, ip_hash)
        self.ip_click_windows: dict[tuple[str, str], deque[datetime]] = defaultdict(deque)
        self.flagged_ips: set[tuple[str, str]] = set()
        # 5-min tumbling window state per (window_start, campaign_id)
        self.window_state: dict[tuple[datetime, str], dict[str, Any]] = defaultdict(
            lambda: {
                "raw_clicks": 0,
                "ivt_clicks": 0,
                "raw_spend_usd": 0.0,
                "clean_spend_usd": 0.0,
                "conversions": 0,
                "conversion_value_usd": 0.0,
            }
        )
        self.click_to_campaign: dict[str, tuple[datetime, str]] = {}
        self.running = True

    def process_click(self, event: dict[str, Any]) -> None:
        ts = datetime.fromisoformat(event["event_ts"]).astimezone(timezone.utc)
        camp_id = event["campaign_id"]
        ip_hash = event["ip_hash"]
        cpc = float(event["cpc_usd"])
        key = (camp_id, ip_hash)

        # 1. Maintain 1-minute sliding window for click-fraud detection
        dq = self.ip_click_windows[key]
        dq.append(ts)
        cutoff = ts - timedelta(seconds=60)
        while dq and dq[0] < cutoff:
            dq.popleft()

        fraud_eval = evaluate_click_fraud(
            ClickWindowMetrics(
                campaign_id=camp_id,
                ip_hash=ip_hash,
                clicks_in_1m=len(dq),
                baseline_mean_clicks=2.0,
                baseline_std_clicks=1.0,
            )
        )

        is_ivt = fraud_eval["is_ivt"] or (key in self.flagged_ips)
        if fraud_eval["is_ivt"] and key not in self.flagged_ips:
            self.flagged_ips.add(key)
            alert_id = f"{camp_id}:{ip_hash}:{int(ts.timestamp() // 60)}"
            with self.conn.cursor() as cur:
                cur.execute(
                    """
                    INSERT INTO ivt_fraud_alerts (alert_id, detected_at, campaign_id, ip_hash, clicks_in_1m, z_score, action)
                    VALUES (%s, %s, %s, %s, %s, %s, %s)
                    ON CONFLICT (alert_id) DO UPDATE SET
                        clicks_in_1m = EXCLUDED.clicks_in_1m,
                        z_score = EXCLUDED.z_score;
                    """,
                    (alert_id, ts, camp_id, ip_hash, fraud_eval["clicks_in_1m"], fraud_eval["z_score"], fraud_eval["action"]),
                )
            print(f"[IVT ALERT] Excluded {ip_hash} on {camp_id} ({fraud_eval['clicks_in_1m']} clicks/min, Z={fraud_eval['z_score']})")

        # 2. Aggregate into 5-minute tumbling window
        win_start = _floor_window(ts, minutes=5)
        state = self.window_state[(win_start, camp_id)]
        state["raw_clicks"] += 1
        state["raw_spend_usd"] += cpc
        if is_ivt:
            state["ivt_clicks"] += 1
        else:
            state["clean_spend_usd"] += cpc

        self.click_to_campaign[event["event_id"]] = (win_start, camp_id)

    def process_conversion(self, event: dict[str, Any]) -> None:
        ts = datetime.fromisoformat(event["event_ts"]).astimezone(timezone.utc)
        camp_id = event["campaign_id"]
        val = float(event["conversion_value_usd"])
        click_id = event["click_id"]

        # Attribute conversion back to click window if present, else event window
        win_start, resolved_camp = self.click_to_campaign.get(click_id, (_floor_window(ts, 5), camp_id))
        state = self.window_state[(win_start, resolved_camp)]
        state["conversions"] += 1
        state["conversion_value_usd"] += val

    def flush_to_postgres(self) -> None:
        if not self.window_state:
            return
        with self.conn.cursor() as cur:
            for (win_start, camp_id), st in list(self.window_state.items()):
                cfg = CAMPAIGN_CONFIGS.get(camp_id, {"target_roas": 2.5, "hourly_budget_usd": 100.0})
                # Scale 5-min window budget to 1/12th of hourly budget
                window_budget = cfg["hourly_budget_usd"] / 12.0
                pacing = evaluate_campaign_roas_pacing(
                    CampaignPacingMetrics(
                        campaign_id=camp_id,
                        raw_spend_usd=st["raw_spend_usd"],
                        clean_spend_usd=st["clean_spend_usd"],
                        conversion_value_usd=st["conversion_value_usd"],
                        target_roas=cfg["target_roas"],
                        hourly_budget_usd=window_budget,
                    )
                )
                cur.execute(
                    """
                    INSERT INTO campaign_window_metrics (
                        window_start, campaign_id, raw_clicks, ivt_clicks,
                        raw_spend_usd, clean_spend_usd, ivt_savings_usd,
                        conversions, conversion_value_usd, clean_roas, pacing_ratio, action, updated_at
                    )
                    VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, NOW())
                    ON CONFLICT (window_start, campaign_id) DO UPDATE SET
                        raw_clicks = EXCLUDED.raw_clicks,
                        ivt_clicks = EXCLUDED.ivt_clicks,
                        raw_spend_usd = EXCLUDED.raw_spend_usd,
                        clean_spend_usd = EXCLUDED.clean_spend_usd,
                        ivt_savings_usd = EXCLUDED.ivt_savings_usd,
                        conversions = EXCLUDED.conversions,
                        conversion_value_usd = EXCLUDED.conversion_value_usd,
                        clean_roas = EXCLUDED.clean_roas,
                        pacing_ratio = EXCLUDED.pacing_ratio,
                        action = EXCLUDED.action,
                        updated_at = NOW();
                    """,
                    (
                        win_start,
                        camp_id,
                        st["raw_clicks"],
                        st["ivt_clicks"],
                        pacing["raw_spend_usd"],
                        pacing["clean_spend_usd"],
                        pacing["ivt_savings_usd"],
                        st["conversions"],
                        round(st["conversion_value_usd"], 2),
                        pacing["clean_roas"],
                        pacing["pacing_ratio"],
                        pacing["action"],
                    ),
                )

    def run(self) -> None:
        print("Consuming Kafka streams (ad.clicks, ad.conversions) -> PostgreSQL...")
        last_flush = time.monotonic()
        try:
            while self.running:
                msg = self.consumer.poll(0.5)
                if msg is not None and not msg.error():
                    payload = json.loads(msg.value().decode("utf-8"))
                    if msg.topic() == "ad.clicks":
                        self.process_click(payload)
                    elif msg.topic() == "ad.conversions":
                        self.process_conversion(payload)

                if time.monotonic() - last_flush >= 2.0:
                    self.flush_to_postgres()
                    self.consumer.commit(asynchronous=True)
                    last_flush = time.monotonic()
        except KeyboardInterrupt:
            print("Shutting down stream consumer...")
        finally:
            self.flush_to_postgres()
            self.consumer.commit(asynchronous=False)
            self.consumer.close()
            self.conn.close()


if __name__ == "__main__":
    processor = RealTimeRoasConsumer()
    signal.signal(signal.SIGINT, lambda *_: setattr(processor, "running", False))
    processor.run()