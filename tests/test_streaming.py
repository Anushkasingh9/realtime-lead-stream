"""Reliability tests for the partitioned broker, stream consumer, watermarking, and DLQ."""

from __future__ import annotations

import json
from datetime import datetime, timedelta, timezone
from pathlib import Path

import duckdb

from src.broker import LocalEventBroker
from src.consumer import DEFAULT_GROUP, TOPIC_NAME, consume_once
from src.producer import build_event_stream


def test_key_hash_partitioning_is_deterministic(tmp_path: Path) -> None:
    broker = LocalEventBroker(db_path=tmp_path / "broker.db", num_partitions=3)
    p1 = broker.partition_for_key("LEAD-0042")
    p2 = broker.partition_for_key("LEAD-0042")
    assert p1 == p2
    assert 0 <= p1 < 3


def test_consume_drains_lag_and_routes_invalid_to_dlq(tmp_path: Path) -> None:
    broker = LocalEventBroker(db_path=tmp_path / "broker.db", num_partitions=3)
    dw_path = tmp_path / "dw.duckdb"
    messages, stats = build_event_stream(count=150, seed=7)
    broker.publish_batch(TOPIC_NAME, messages)

    summary = consume_once(broker, warehouse_path=dw_path)

    assert summary["polled"] == 150
    assert summary["dlq_routed"] == stats["schema_errors_injected"] + stats["malformed_json_injected"]
    assert all(p["lag"] == 0 for p in broker.topic_stats(TOPIC_NAME, DEFAULT_GROUP))


def test_crash_replay_produces_zero_duplicates(tmp_path: Path) -> None:
    broker = LocalEventBroker(db_path=tmp_path / "broker.db", num_partitions=3)
    dw_path = tmp_path / "dw.duckdb"
    messages, _ = build_event_stream(count=100, seed=11)
    broker.publish_batch(TOPIC_NAME, messages)

    consume_once(broker, warehouse_path=dw_path)
    con = duckdb.connect(str(dw_path), read_only=True)
    count_first = con.execute("SELECT COUNT(*) FROM events_clean").fetchone()[0]
    con.close()

    # Simulate consumer crash before offset commit: reset all offsets back to -1
    broker.commit_offsets(DEFAULT_GROUP, TOPIC_NAME, {0: -1, 1: -1, 2: -1})
    second = consume_once(broker, warehouse_path=dw_path)

    con = duckdb.connect(str(dw_path), read_only=True)
    count_second = con.execute("SELECT COUNT(*) FROM events_clean").fetchone()[0]
    con.close()

    assert second["inserted_clean"] == 0
    assert count_first == count_second


def test_watermark_flags_late_events_and_windows_reconcile(tmp_path: Path) -> None:
    broker = LocalEventBroker(db_path=tmp_path / "broker.db", num_partitions=3)
    dw_path = tmp_path / "dw.duckdb"
    now = datetime(2026, 12, 29, 12, 0, 0, tzinfo=timezone.utc)

    on_time = {
        "event_id": "EVT-ONTIME-1",
        "lead_id": "LEAD-0001",
        "account_domain": "acme.io",
        "event_type": "demo_form_submit",
        "channel": "organic",
        "event_time_utc": now.isoformat(),
        "deal_estimate_usd": 15000.0,
    }
    late = {
        "event_id": "EVT-LATE-1",
        "lead_id": "LEAD-0001",
        "account_domain": "acme.io",
        "event_type": "pricing_view",
        "channel": "linkedin",
        "event_time_utc": (now - timedelta(minutes=15)).isoformat(),
        "deal_estimate_usd": 15000.0,
    }
    broker.publish_batch(
        TOPIC_NAME,
        [("LEAD-0001", json.dumps(on_time)), ("LEAD-0001", json.dumps(late))],
    )

    summary = consume_once(broker, warehouse_path=dw_path, watermark_lag_minutes=5)
    assert summary["inserted_clean"] == 2
    assert summary["late_events"] == 1

    con = duckdb.connect(str(dw_path), read_only=True)
    try:
        clean_total = con.execute("SELECT COUNT(*) FROM events_clean").fetchone()[0]
        win_total = con.execute("SELECT SUM(total_events) FROM window_metrics_1m").fetchone()[0]
        assert clean_total == win_total == 2

        lateness = con.execute(
            "SELECT lateness_sec FROM events_clean WHERE event_id = 'EVT-LATE-1'"
        ).fetchone()[0]
        assert lateness == 600.0  # 15 min old vs 5 min watermark = 10 min (600s) late
    finally:
        con.close()
