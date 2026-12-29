# Real-Time Lead & Clickstream Event Pipeline

[![Live Dashboard](https://img.shields.io/badge/Live%20Dashboard-Streamlit-FF4B4B?style=for-the-badge&logo=streamlit&logoColor=white)](https://realtime-lead-stream-zm3jym3vzwvkvssxh7z85z.streamlit.app/)
[![CI](https://github.com/Anushkasingh9/realtime-lead-stream/actions/workflows/ci.yml/badge.svg)](https://github.com/Anushkasingh9/realtime-lead-stream/actions/workflows/ci.yml)

**Live Demo:** https://realtime-lead-stream-zm3jym3vzwvkvssxh7z85z.streamlit.app/

A lightweight, crash-safe event streaming pipeline that demonstrates the core engineering primitives of **Kafka / Redpanda** and **Flink**—**partitioned topics, consumer offsets, at-least-once delivery, idempotent deduplication, event-time watermarking, 1-minute tumbling windows, and Dead-Letter Queue (DLQ) replay**—running cleanly on an **8 GB RAM laptop** with zero daemon overhead.

---

## Architecture

```mermaid
flowchart LR
    P["Event Producer<br/>(src/producer.py)<br/>Valid · Dupes · Late · Bad JSON"]
    B["Partitioned WAL Broker<br/>(src/broker.py)<br/>lead_events · 3 Partitions<br/>md5(lead_id) % 3 · Offsets"]
    C["Stream Consumer<br/>(src/consumer.py)<br/>Pydantic v2 Validation<br/>5m Watermark · 1m Windows"]
    DW["DuckDB Analytical Sink<br/>events_clean<br/>window_metrics_1m<br/>consumer_runs"]
    DLQ["Dead-Letter Queue<br/>dlq_events<br/>(src/replay_dlq.py)"]
    UI["Live Ops & Funnel Monitor<br/>(dashboard/app.py)<br/>Streamlit + Plotly"]

    P --> B
    B --> C
    C -->|"Valid & deduped"| DW
    C -. "Malformed / schema error" .-> DLQ
    DLQ -. "Replay CLI" .-> B
    DW --> UI
    DLQ --> UI
    B -. "Partition lag" .-> UI
```

---

## Verified Benchmarks & Reconciliation

**Exact reconciliation on 600-event run (`seed=42`):**
`536` clean + `22` duplicates skipped + `42` DLQ routed = **`600` exact** · Post-consume lag: **`0` across all 3 partitions** · `32` late events flagged past the 5-minute watermark.

**Isolated throughput benchmark (`python -m src.benchmark`):**

| Events | Publish (ms) | Publish (evt/s) | Consume (ms) | Consume (evt/s) | Clean | Dupes | DLQ |
| ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| **500** | 10.5 | **47,480.2** | 1,049.6 | **476.4** | 451 | 20 | 29 |
| **1,500** | 21.8 | **68,700.2** | 1,638.2 | **915.6** | 1,369 | 55 | 76 |
| **3,000** | 25.1 | **119,509.5** | 3,223.7 | **930.6** | 2,708 | 116 | 176 |

**Automated tests (`pytest -v`):** **4 / 4 passed (`2.35 s`)** — deterministic partitioning, lag drain & DLQ routing, crash-replay zero duplicates, and exact 10-minute lateness watermark math.

---

## Key Engineering Decisions & Trade-offs

1. **Why a SQLite WAL partitioned broker instead of local Kafka/ZooKeeper?**
   Running Kafka/Redpanda in Docker Desktop consumes 3–5 GB RAM on Windows. Implementing the exact same primitives (`partition = md5(key) % N`, monotonic offsets, persistent consumer group commits, lag calculation) behind a clean broker interface proves deep understanding of streaming internals while keeping the project runnable in <150 MB RAM. In production, swap the broker class for Redpanda or Redis Streams.
2. **Why commit DuckDB *before* committing broker offsets?**
   Guarantees **at-least-once consumption with zero silent data loss**. If the consumer crashes between the two commits, re-polling replays those messages and `event_id` deduplication safely discards duplicates—yielding effectively **exactly-once analytics**.
3. **Why flag late events instead of dropping them?**
   In B2B sales analytics, a demo form submission arriving 12 minutes late still represents a real buyer! Flagging `is_late = TRUE` with exact `lateness_sec` preserves revenue accuracy while making upstream latency visible in `window_metrics_1m`.
4. **Why isolate poison pills in a Dead-Letter Queue (`dlq_events`)?**
   One malformed JSON string or negative `deal_estimate_usd` should never halt the entire consumer group. Structured Pydantic v2 errors land in `dlq_events` and can be inspected and replayed via `src/replay_dlq.py`.

---

## Quick Start

```powershell
# 1. Setup virtual environment
python -m venv .venv
.\.venv\Scripts\Activate.ps1
pip install -r requirements.txt

# 2. Publish 600 events across 3 partitions
python -m src.producer --count 600 --seed 42

# 3. Consume into DuckDB (validates, dedupes, watermarks, builds 1m windows)
python -m src.consumer

# 4. Inspect Dead-Letter Queue
python -m src.replay_dlq --action inspect

# 5. Run tests & throughput benchmark
pytest -v
python -m src.benchmark

# 6. Launch live ops & funnel dashboard (includes '+200 Live Events' simulator)
streamlit run dashboard/app.py
```

---

## Project Structure

```text
realtime-lead-stream/
├── dashboard/app.py            # 3-tab Streamlit + Plotly ops monitor & live simulator
├── src/
│   ├── broker.py               # Durable partitioned append-only broker (SQLite WAL)
│   ├── schemas.py              # Strict Pydantic v2 LeadEvent contract
│   ├── producer.py             # Simulated B2B buyer-intent stream w/ real hazards
│   ├── consumer.py             # Crash-safe consumer, watermarking, 1m windows, DLQ
│   ├── replay_dlq.py           # DLQ inspection & replay CLI (--dry-run supported)
│   └── benchmark.py            # Isolated publish/consume throughput benchmark
├── tests/test_streaming.py     # Partition, DLQ, crash-replay & watermark tests
├── .github/workflows/ci.yml    # Automated CI running pytest, E2E stream & benchmark
├── Dockerfile                  # Containerized streaming pipeline blueprint
├── pyproject.toml              # pytest configuration
└── requirements.txt            # Lightweight dependencies
```

---

## Build Log
- [x] **Day 1:** Partitioned WAL broker, Pydantic v2 schemas, realistic event producer
- [x] **Day 2:** Crash-safe stream consumer, deduplication, 5m watermarking, 1m windows, DLQ replay & `pytest`
- [x] **Day 3:** Throughput benchmark (`119.5k evt/s` pub, `930.6 evt/s` consume) & live 3-tab Streamlit monitor
- [x] **Day 4:** Mermaid architecture README, engineering trade-offs, `Dockerfile` & GitHub Actions CI
