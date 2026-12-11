# 🛡️ Ad-Tech Real-Time ROAS Pacing & Click-Fraud (IVT) Guardrail

**Kafka (KRaft) · Python stream processing · PostgreSQL · Streamlit · Docker**

[![CI](https://github.com/AshutoshTembhekar/adtech-realtime-roas-guardrail/actions/workflows/ci.yml/badge.svg)](https://github.com/AshutoshTembhekar/adtech-realtime-roas-guardrail/actions)
[![License: MIT](https://img.shields.io/badge/License-MIT-green.svg)](LICENSE)

A streaming analytics and automated decisioning pipeline that watches live ad clicks and delayed conversions, **filters out click-fraud (Invalid Traffic) bursts as they happen**, and recommends budget and bid changes **before a poor-ROAS campaign burns through its daily spend**.

![Live Ops Console](docs/dashboard_preview.png)

*The Streamlit ops console, reading campaign metrics and recommendations from PostgreSQL.*

---

## 🎯 The Problem

Ad platforms report performance with a delay, and bot traffic inflates spend while contributing nothing:

- **Click fraud (IVT)** drains budget and makes campaigns look worse than they are.
- **Conversions arrive late**, so ROAS looks artificially low in the first minutes after a click.
- **Daily budget reviews are too slow.** By the time a human spots a bad campaign, the money is gone.

## ✅ What This Project Does

| Capability | How it works |
|---|---|
| **Detect click-fraud bursts** | A 1-minute sliding window per `(campaign_id, ip_hash)` flags signatures with a rolling Z-score above 3.5 or a hard click cap, then excludes those clicks from **Clean Spend** |
| **Attribute delayed conversions** | Conversions that arrive 15–90 seconds late are matched back to the click window they came from, so ROAS isn't distorted by timing |
| **Compare raw vs clean performance** | A 5-minute tumbling window per campaign computes raw and clean spend and ROAS side by side |
| **Recommend actions** | A decision engine checks ROAS against target and spend against hourly pacing, then emits a recommendation |
| **Survive bad data and restarts** | Pydantic validation routes malformed events to a dead letter queue; PostgreSQL upserts keep replays from creating duplicate rows |

> **Metric definitions.** ROAS = conversion value ÷ ad spend. **Clean ROAS** uses spend after fraudulent clicks are removed.

> **About the data.** Events come from the built-in simulator in `src/producer.py` (diurnal traffic, Exact / Phrase / Broad match types, 20-click bot bursts, 5% late arrivals). No real ad account or user data is used, and the system does not call the Google Ads API.

---

## 🏗️ System Architecture

```mermaid
flowchart LR
    subgraph Producer["Event Simulator (src/producer.py)"]
        P1["Diurnal Ad Clicks<br/>(Exact / Phrase / Broad)"]
        P2["20-Click IVT Bot Bursts<br/>& 5% Late Arrivals"]
        P3["Delayed Conversions<br/>(15s–90s Attribution Lag)"]
        P4["Pydantic Validation"]
    end

    subgraph Kafka["Apache Kafka (KRaft Mode)"]
        T1[("ad.clicks<br/>(3 partitions)")]
        T2[("ad.conversions<br/>(3 partitions)")]
        T3[("dlq.ad_events<br/>(Dead Letter Queue)")]
    end

    subgraph Processor["Stateful Stream Processor (src/stream_processor.py)"]
        W1["1-Min Sliding Window<br/>per (campaign_id, ip_hash)<br/>Z-Score > 3.5 / Hard Cap"]
        W2["5-Min Tumbling Window<br/>per campaign_id<br/>Raw vs. Clean Spend & ROAS"]
        DE["Decision Engine<br/>(src/decision_engine.py)"]
    end

    subgraph Storage["Serving & Ops Layer"]
        PG[("PostgreSQL 16<br/>Idempotent Upserts<br/>(Port 5433)")]
        UI["Streamlit Ops Console<br/>(dashboard/app.py)"]
    end

    P1 & P2 & P3 --> P4
    P4 -- Valid Clicks --> T1
    P4 -- Valid Conversions --> T2
    P4 -- Schema Errors --> T3

    T1 --> W1
    T1 & T2 --> W2
    W1 & W2 --> DE
    DE --> PG
    PG --> UI
```

---

## 🤖 Decision Engine Actions

The engine in `src/decision_engine.py` turns window metrics into one of these recommendations:

| Action | Intent |
|---|---|
| `EXCLUDE_IP_SIGNATURE` | Remove a bot signature (Z-score above 3.5 or hard click cap) from clean spend |
| `THROTTLE_BUDGET` | Slow spend on a campaign running below its target ROAS |
| `LOWER_BROAD_BIDS` | Cut bids on broad-match traffic that is dragging ROAS down |
| `SCALE_BUDGET` | Add budget to a campaign beating its target ROAS with pacing room |
| `HOLD` | Do nothing; the campaign is within tolerance |

<!-- TODO: add a table with the exact thresholds and conditions for each action (target ROAS, pacing limits, minimum spend or click counts) from decision_engine.py -->

All business and statistical logic lives in this one module, with no Kafka dependency, so it can be tested offline.

---

## 🧰 Tech Stack

| Layer | Tools |
|---|---|
| Streaming | Apache Kafka (KRaft mode, no ZooKeeper), Kafka UI |
| Processing | Python stateful stream processor with sliding and tumbling windows |
| Data contracts | Pydantic event schemas, dead letter queue |
| Storage | PostgreSQL 16 with idempotent `ON CONFLICT ... DO UPDATE` upserts |
| Serving | Streamlit ops console |
| Quality | Pytest (offline), GitHub Actions CI |
| Infrastructure | Docker Compose |

---

## 🗂️ Repository Structure

```mermaid
flowchart TD
    Root["adtech-realtime-roas-guardrail/"]
    Root --> GH[".github/workflows/ci.yml"]
    Root --> SRC["src/"]
    Root --> DASH["dashboard/"]
    Root --> TESTS["tests/"]
    Root --> DC["docker-compose.yml"]
    Root --> PYPROJ["pyproject.toml"]
    Root --> REQ["requirements.txt"]
    Root --> GIT[".gitignore"]
    Root --> LIC["LICENSE<br/>(MIT)"]
    Root --> README["README.md"]

    SRC --> INIT["__init__.py"]
    SRC --> SCHEMAS["schemas.py<br/>(Pydantic Event Contracts)"]
    SRC --> ENGINE["decision_engine.py<br/>(IVT Z-Score & ROAS Guardrails)"]
    SRC --> PROD["producer.py<br/>(Kafka Traffic & Chaos Generator)"]
    SRC --> PROC["stream_processor.py<br/>(Windowed Consumer & PG Upsert)"]

    DASH --> APP["app.py<br/>(Live Streamlit Ops Console)"]
    TESTS --> TEST_ENG["test_decision_engine.py<br/>(Offline Pytest Suite)"]
```

---

## 🚀 Quickstart

**Prerequisites:** Python 3 (see `pyproject.toml` for the exact version), Docker Desktop, Git.

### 1. Install

```bash
git clone https://github.com/AshutoshTembhekar/adtech-realtime-roas-guardrail.git
cd adtech-realtime-roas-guardrail
```

<details open>
<summary><b>macOS / Linux</b></summary>

```bash
python -m venv .venv
source .venv/bin/activate
pip install -r requirements.txt
```

</details>

<details>
<summary><b>Windows (PowerShell)</b></summary>

```powershell
py -m venv .venv
.\.venv\Scripts\Activate.ps1
py -m pip install -r requirements.txt
```

</details>

### 2. Run the offline tests (no Kafka needed)

```bash
python -m pytest -v
```

### 3. Start Kafka, Kafka UI and PostgreSQL

```bash
docker compose up -d
```

| Service | Address |
|---|---|
| Kafka UI | http://localhost:8080 |
| PostgreSQL | `localhost:5433` |

### 4. Start the pipeline (three terminals, venv activated in each)

```bash
# Terminal 1: event producer (--eps sets events per second)
python -m src.producer --eps 5

# Terminal 2: stream processor
python -m src.stream_processor

# Terminal 3: live ops console
python -m streamlit run dashboard/app.py
```

On Windows PowerShell, use `py` instead of `python`.

### 5. Check that it works

- In Kafka UI, the topics `ad.clicks` and `ad.conversions` should be filling with messages; `dlq.ad_events` collects any rejected events.
- Streamlit opens at http://localhost:8501 by default.

### 6. Stop

Press `Ctrl+C` in each terminal, then:

```bash
docker compose down        # add -v to also delete the PostgreSQL data
```

---

## ⚠️ Limitations & Design Notes

- **Simulated traffic.** Fraud patterns are generated by the producer, so detection quality on real ad traffic is untested.
- **Rolling Z-score** assumes a roughly stable baseline per signature; the hard click cap covers cases where the baseline is too thin to estimate.
- **Recommendations only.** The engine suggests actions; it does not apply them to any ad platform.
- **Single-machine setup.** Docker Compose runs one Kafka broker and one database, which is fine for a demo but not a production deployment.

---

## 🔮 Possible Extensions

- Apply recommendations through the Google Ads API behind a human-approval step
- Add Schema Registry (Avro or Protobuf) for event contracts
- Replace the Z-score with a robust (median/MAD) detector and compare false-positive rates
- Add Prometheus and Grafana for pipeline health metrics such as consumer lag and DLQ volume

---

## 📄 License

This project is released under the [MIT License](LICENSE). You are free to use, modify and distribute it, provided the copyright notice is kept.

---

## 👤 Author

**Ashutosh Tembhekar**: Data Analytics Portfolio

[GitHub](https://github.com/AshutoshTembhekar) | [LinkedIn](https://www.linkedin.com/in/ashutoshtembhekar/)