from __future__ import annotations

import argparse
import hashlib
import json
import random
import time
import uuid
from datetime import datetime, timedelta, timezone
from typing import Any

from confluent_kafka import Producer
from pydantic import ValidationError

from src.schemas import AdClickEvent, AdConversionEvent

CAMPAIGNS = [
    {"campaign_id": "camp_brand_exact", "ad_group_id": "ag_core_brand", "match_type": "Exact", "cpc_range": (0.8, 1.8), "cvr": 0.14, "aov": 110.0},
    {"campaign_id": "camp_generic_broad", "ad_group_id": "ag_discovery_broad", "match_type": "Broad", "cpc_range": (2.2, 5.5), "cvr": 0.04, "aov": 85.0},
    {"campaign_id": "camp_competitor_phrase", "ad_group_id": "ag_comp_conquest", "match_type": "Phrase", "cpc_range": (1.8, 4.0), "cvr": 0.06, "aov": 95.0},
]

DEVICES = ["Mobile", "Desktop", "Tablet"]
REGIONS = ["US-CA", "US-NY", "US-TX", "IN-MH", "IN-KA", "UK-LON"]


def _short_hash(seed: str) -> str:
    return hashlib.sha256(seed.encode("utf-8")).hexdigest()[:12]


class AdTrafficGenerator:
    def __init__(self, bootstrap_servers: str) -> None:
        self.producer = Producer({"bootstrap.servers": bootstrap_servers, "acks": "all"})
        self.pending_conversions: list[tuple[datetime, dict[str, Any]]] = []
        self.normal_ips = [_short_hash(f"user_ip_{i}") for i in range(400)]
        self.normal_uas = [_short_hash(f"ua_{i}") for i in range(40)]

    def _emit(self, topic: str, key: str, payload: dict[str, Any]) -> None:
        self.producer.produce(
            topic=topic,
            key=key.encode("utf-8"),
            value=json.dumps(payload, default=str).encode("utf-8"),
        )
        self.producer.poll(0)

    def emit_validated_event(self, raw_payload: dict[str, Any], target_topic: str) -> None:
        try:
            if raw_payload.get("event_type") == "click":
                event = AdClickEvent(**raw_payload)
            else:
                event = AdConversionEvent(**raw_payload)
            self._emit(target_topic, event.campaign_id, event.model_dump(mode="json"))
        except ValidationError as exc:
            dlq_record = {
                "failed_at": datetime.now(timezone.utc).isoformat(),
                "target_topic": target_topic,
                "errors": exc.errors(),
                "raw_payload": raw_payload,
            }
            self._emit("dlq.ad_events", str(raw_payload.get("campaign_id", "unknown")), dlq_record)

    def generate_click(self, now: datetime, force_bot_ip: str | None = None) -> None:
        camp = random.choice(CAMPAIGNS)
        is_bot = force_bot_ip is not None
        # Inject 5% late-arriving events (3 to 8 minutes behind wall clock)
        lag_seconds = random.randint(180, 480) if random.random() < 0.05 else 0
        event_ts = now - timedelta(seconds=lag_seconds)

        click_id = f"clk_{uuid.uuid4().hex[:12]}"
        payload: dict[str, Any] = {
            "event_type": "click",
            "event_id": click_id,
            "event_ts": event_ts,
            "campaign_id": camp["campaign_id"],
            "ad_group_id": camp["ad_group_id"],
            "match_type": camp["match_type"],
            "device": "Mobile" if is_bot else random.choice(DEVICES),
            "geo_region": random.choice(REGIONS),
            "ip_hash": force_bot_ip if is_bot else random.choice(self.normal_ips),
            "user_agent_hash": _short_hash("headless_bot_ua") if is_bot else random.choice(self.normal_uas),
            "cpc_usd": round(random.uniform(*camp["cpc_range"]), 2),
        }

        # Inject 1% malformed payloads to test Dead Letter Queue routing
        if not is_bot and random.random() < 0.01:
            payload["cpc_usd"] = -9.99

        self.emit_validated_event(payload, "ad.clicks")

        # Schedule delayed conversion for legitimate clicks
        if not is_bot and payload["cpc_usd"] > 0 and random.random() < camp["cvr"]:
            conv_delay = timedelta(seconds=random.randint(15, 90))  # Compressed demo delay (15-90s)
            conv_ts = event_ts + conv_delay
            conv_payload = {
                "event_type": "conversion",
                "conversion_id": f"conv_{uuid.uuid4().hex[:12]}",
                "click_id": click_id,
                "campaign_id": camp["campaign_id"],
                "event_ts": conv_ts,
                "conversion_value_usd": round(camp["aov"] * random.uniform(0.7, 1.5), 2),
            }
            self.pending_conversions.append((conv_ts, conv_payload))

    def flush_due_conversions(self, now: datetime) -> int:
        due = [item for item in self.pending_conversions if item[0] <= now]
        self.pending_conversions = [item for item in self.pending_conversions if item[0] > now]
        for _, conv_payload in due:
            self.emit_validated_event(conv_payload, "ad.conversions")
        return len(due)

    def run(self, events_per_sec: float = 5.0, bot_burst_interval_sec: int = 25) -> None:
        last_burst = time.monotonic()
        sleep_interval = 1.0 / max(events_per_sec, 0.5)
        print(f"Streaming ad events at ~{events_per_sec} events/sec (Ctrl+C to stop)...")

        try:
            while True:
                now = datetime.now(timezone.utc)
                self.generate_click(now)

                # Periodically inject a 20-click bot burst from a single IP signature
                if time.monotonic() - last_burst >= bot_burst_interval_sec:
                    bot_ip = _short_hash(f"bot_farm_{int(time.time())}")
                    print(f"[INJECT] Emitting 20-click IVT bot burst from ip_hash={bot_ip}")
                    for _ in range(20):
                        self.generate_click(now, force_bot_ip=bot_ip)
                    last_burst = time.monotonic()

                emitted_convs = self.flush_due_conversions(now)
                if emitted_convs:
                    print(f"[CONV] Flushed {emitted_convs} attributed conversions")

                time.sleep(sleep_interval)
        except KeyboardInterrupt:
            print("Flushing remaining Kafka buffers...")
        finally:
            self.producer.flush(10)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="Google Ads Real-Time Event Producer")
    parser.add_argument("--bootstrap-servers", default="localhost:9092")
    parser.add_argument("--eps", type=float, default=5.0, help="Baseline clicks per second")
    args = parser.parse_args()

    generator = AdTrafficGenerator(bootstrap_servers=args.bootstrap_servers)
    generator.run(events_per_sec=args.eps)