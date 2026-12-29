# Real-Time Lead & Clickstream Event Pipeline (Project 2)

A lightweight, production-style streaming pipeline built for **8 GB RAM laptops** (zero Docker/JVM daemon overhead) that demonstrates the exact core patterns of Kafka/Redpanda event engineering:

- **Partitioned Append-Only Broker** (`src/broker.py`, SQLite WAL): key-hashed partitioning (`lead_id`), monotonic offsets, persistent consumer offsets, and lag inspection.
- **Strict Event Contracts** (`src/schemas.py`, Pydantic v2): schema-on-write validation before analytics sinks.
- **Realistic Stream Producer** (`src/producer.py`): generates B2B buyer-intent events with duplicates, out-of-order late events, schema errors, and malformed JSON.
- **Stream Consumer + DLQ + Replay** (`src/consumer.py`, `src/replay_dlq.py`): crash-safe DuckDB-first offset commits, idempotent `event_id` deduplication, 5-minute late-event watermarking, 1-minute tumbling windows, and Dead-Letter Queue inspection/replay.
- **Live Ops & Funnel Dashboard** *(Day 3)*: Streamlit + Plotly monitor for throughput, consumer lag, DLQ rate, and conversion signals.

## Progress
- [x] **Day 1:** Partitioned WAL broker, Pydantic v2 schemas, realistic event producer
- [x] **Day 2:** Stream consumer, deduplication, watermarking, tumbling windows, DLQ replay & `pytest`
- [ ] **Day 3:** Throughput benchmark + live Streamlit ops/funnel dashboard
- [ ] **Day 4:** Architecture README, `Dockerfile`, GitHub Actions CI & live deploy
