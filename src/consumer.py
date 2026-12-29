"""Crash-safe stream consumer with Pydantic validation, deduplication, watermarking, and DLQ.

Demonstrates core Kafka/Flink streaming engineering guarantees:
  1. At-least-once consumption -> effectively exactly-once sink via event_id deduplication
  2. Strict DuckDB-first commit ordering: sink commits BEFORE broker offset commit
  3. Schema-on-write validation with Pydantic v2 -> failures route to dlq_events
  4. Event-time watermarking (default 5 min) -> late events flagged & tracked, never lost
  5. 1-minute tumbling window aggregations (window_metrics_1m)
"""

from __future__ import annotations

import argparse
import json
import sys
import time
import uuid
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any

import duckdb
from pydantic import ValidationError

from src.broker import DEFAULT_BROKER_PATH, BrokerMessage, LocalEventBroker
from src.schemas import LeadEvent

if hasattr(sys.stdout, "reconfigure"):
    sys.stdout.reconfigure(encoding="utf-8", errors="replace")

DEFAULT_WAREHOUSE_PATH = Path(__file__).resolve().parent.parent / "data" / "stream_dw.duckdb"
TOPIC_NAME = "lead_events"
DEFAULT_GROUP = "lead_analytics_v1"


def ensure_sink_schema(con: duckdb.DuckDBPyConnection) -> None:
    con.execute(
        """
        CREATE TABLE IF NOT EXISTS events_clean (
            event_id VARCHAR NOT NULL,
            lead_id VARCHAR NOT NULL,
            account_domain VARCHAR NOT NULL,
            event_type VARCHAR NOT NULL,
            channel VARCHAR NOT NULL,
            event_time_utc TIMESTAMPTZ NOT NULL,
            processing_time_utc TIMESTAMPTZ NOT NULL,
            window_start_utc TIMESTAMPTZ NOT NULL,
            is_late BOOLEAN NOT NULL,
            lateness_sec DOUBLE NOT NULL,
            page_path VARCHAR,
            deal_estimate_usd DOUBLE,
            campaign_id VARCHAR,
            broker_partition INTEGER NOT NULL,
            broker_offset BIGINT NOT NULL
        )
        """
    )
    con.execute(
        """
        CREATE TABLE IF NOT EXISTS dlq_events (
            dlq_id VARCHAR NOT NULL,
            topic VARCHAR NOT NULL,
            broker_partition INTEGER NOT NULL,
            broker_offset BIGINT NOT NULL,
            message_key VARCHAR NOT NULL,
            error_category VARCHAR NOT NULL,
            error_detail VARCHAR NOT NULL,
            raw_payload VARCHAR NOT NULL,
            failed_at_utc TIMESTAMPTZ NOT NULL,
            replayed BOOLEAN NOT NULL DEFAULT FALSE
        )
        """
    )
    con.execute(
        """
        CREATE TABLE IF NOT EXISTS window_metrics_1m (
            window_start_utc TIMESTAMPTZ NOT NULL,
            total_events BIGINT NOT NULL,
            unique_leads BIGINT NOT NULL,
            pricing_views BIGINT NOT NULL,
            demo_submits BIGINT NOT NULL,
            calls_booked BIGINT NOT NULL,
            late_events BIGINT NOT NULL,
            total_est_pipeline_usd DOUBLE NOT NULL,
            updated_at_utc TIMESTAMPTZ NOT NULL
        )
        """
    )
    con.execute(
        """
        CREATE TABLE IF NOT EXISTS consumer_runs (
            run_id VARCHAR NOT NULL,
            consumer_group VARCHAR NOT NULL,
            polled BIGINT NOT NULL,
            inserted_clean BIGINT NOT NULL,
            duplicates_skipped BIGINT NOT NULL,
            late_events BIGINT NOT NULL,
            dlq_routed BIGINT NOT NULL,
            duration_ms DOUBLE NOT NULL,
            events_per_sec DOUBLE NOT NULL,
            ran_at_utc TIMESTAMPTZ NOT NULL
        )
        """
    )


def _floor_minute(dt: datetime) -> datetime:
    utc_dt = dt.astimezone(timezone.utc)
    return utc_dt.replace(second=0, microsecond=0)


def _classify_validation_error(exc: ValidationError) -> tuple[str, str]:
    first = exc.errors()[0]
    loc = ".".join(str(x) for x in first.get("loc", [])) or "payload"
    msg = first.get("msg", "validation error")
    return f"schema_violation:{loc}", f"{loc}: {msg}"


def _refresh_windows(con: duckdb.DuckDBPyConnection, touched_windows: set[datetime], now_utc: datetime) -> None:
    if not touched_windows:
        return
    for win in touched_windows:
        con.execute("DELETE FROM window_metrics_1m WHERE window_start_utc = ?", [win])
        con.execute(
            """
            INSERT INTO window_metrics_1m
            SELECT
                window_start_utc,
                COUNT(*) AS total_events,
                COUNT(DISTINCT lead_id) AS unique_leads,
                COUNT(*) FILTER (WHERE event_type = 'pricing_view') AS pricing_views,
                COUNT(*) FILTER (WHERE event_type = 'demo_form_submit') AS demo_submits,
                COUNT(*) FILTER (WHERE event_type = 'call_booked') AS calls_booked,
                COUNT(*) FILTER (WHERE is_late) AS late_events,
                ROUND(COALESCE(SUM(deal_estimate_usd), 0.0), 2) AS total_est_pipeline_usd,
                ? AS updated_at_utc
            FROM events_clean
            WHERE window_start_utc = ?
            GROUP BY window_start_utc
            """,
            [now_utc, win],
        )


def consume_once(
    broker: LocalEventBroker,
    warehouse_path: Path = DEFAULT_WAREHOUSE_PATH,
    topic: str = TOPIC_NAME,
    consumer_group: str = DEFAULT_GROUP,
    batch_size: int = 300,
    watermark_lag_minutes: int = 5,
) -> dict[str, Any]:
    """Drain all currently available messages from broker in micro-batches."""
    t0 = time.perf_counter()
    now_utc = datetime.now(timezone.utc)
    warehouse_path.parent.mkdir(parents=True, exist_ok=True)

    totals = {
        "polled": 0,
        "inserted_clean": 0,
        "duplicates_skipped": 0,
        "late_events": 0,
        "dlq_routed": 0,
    }

    con = duckdb.connect(str(warehouse_path))
    try:
        ensure_sink_schema(con)

        # Load existing event_ids for idempotent deduplication across crash replays
        seen_ids: set[str] = {
            r[0] for r in con.execute("SELECT event_id FROM events_clean").fetchall()
        }
        # Initialize high-watermark from previously ingested events (if any)
        max_evt_row = con.execute("SELECT MAX(event_time_utc) FROM events_clean").fetchone()
        max_event_time: datetime | None = (
            max_evt_row[0].astimezone(timezone.utc) if max_evt_row and max_evt_row[0] else None
        )

        while True:
            messages: list[BrokerMessage] = broker.poll(
                topic=topic,
                consumer_group=consumer_group,
                batch_size=batch_size,
            )
            if not messages:
                break

            totals["polled"] += len(messages)
            clean_rows: list[tuple] = []
            dlq_rows: list[tuple] = []
            touched_windows: set[datetime] = set()
            batch_offsets: dict[int, int] = {}

            # First pass: validate JSON + Pydantic schema and update high-watermark candidate
            parsed_valid: list[tuple[BrokerMessage, LeadEvent]] = []
            for msg in messages:
                batch_offsets[msg.partition] = max(
                    batch_offsets.get(msg.partition, -1), msg.offset
                )
                try:
                    raw_obj = json.loads(msg.payload)
                except json.JSONDecodeError as exc:
                    dlq_rows.append(
                        (
                            f"DLQ-{uuid.uuid4().hex[:10].upper()}",
                            msg.topic,
                            msg.partition,
                            msg.offset,
                            msg.message_key,
                            "malformed_json",
                            exc.msg,
                            msg.payload,
                            now_utc,
                            False,
                        )
                    )
                    continue

                try:
                    evt = LeadEvent.model_validate(raw_obj)
                except ValidationError as exc:
                    err_cat, err_detail = _classify_validation_error(exc)
                    dlq_rows.append(
                        (
                            f"DLQ-{uuid.uuid4().hex[:10].upper()}",
                            msg.topic,
                            msg.partition,
                            msg.offset,
                            msg.message_key,
                            err_cat,
                            err_detail,
                            msg.payload,
                            now_utc,
                            False,
                        )
                    )
                    continue

                parsed_valid.append((msg, evt))
                evt_utc = evt.event_time_utc.astimezone(timezone.utc)
                if max_event_time is None or evt_utc > max_event_time:
                    max_event_time = evt_utc

            watermark = (
                max_event_time - timedelta(minutes=watermark_lag_minutes)
                if max_event_time is not None
                else None
            )

            # Second pass: dedupe + classify late events + assign 1-minute tumbling window
            for msg, evt in parsed_valid:
                if evt.event_id in seen_ids:
                    totals["duplicates_skipped"] += 1
                    continue
                seen_ids.add(evt.event_id)

                evt_utc = evt.event_time_utc.astimezone(timezone.utc)
                is_late = bool(watermark is not None and evt_utc < watermark)
                lateness_sec = (
                    round((watermark - evt_utc).total_seconds(), 2) if is_late and watermark else 0.0
                )
                if is_late:
                    totals["late_events"] += 1

                win_start = _floor_minute(evt_utc)
                touched_windows.add(win_start)
                clean_rows.append(
                    (
                        evt.event_id,
                        evt.lead_id,
                        evt.account_domain,
                        evt.event_type,
                        evt.channel,
                        evt_utc,
                        now_utc,
                        win_start,
                        is_late,
                        lateness_sec,
                        evt.page_path,
                        evt.deal_estimate_usd,
                        evt.campaign_id,
                        msg.partition,
                        msg.offset,
                    )
                )

            # Crash-safe ordering: commit DuckDB sink FIRST, broker offsets SECOND!
            con.execute("BEGIN TRANSACTION")
            try:
                if clean_rows:
                    con.executemany(
                        """
                        INSERT INTO events_clean VALUES (
                            ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?
                        )
                        """,
                        clean_rows,
                    )
                if dlq_rows:
                    con.executemany(
                        """
                        INSERT INTO dlq_events VALUES (
                            ?, ?, ?, ?, ?, ?, ?, ?, ?, ?
                        )
                        """,
                        dlq_rows,
                    )
                _refresh_windows(con, touched_windows, now_utc)
                con.execute("COMMIT")
            except Exception:
                con.execute("ROLLBACK")
                raise

            broker.commit_offsets(consumer_group, topic, batch_offsets)
            totals["inserted_clean"] += len(clean_rows)
            totals["dlq_routed"] += len(dlq_rows)

        duration_ms = round((time.perf_counter() - t0) * 1000.0, 2)
        eps = round((totals["polled"] / (duration_ms / 1000.0)), 1) if duration_ms > 0 else 0.0

        con.execute(
            """
            INSERT INTO consumer_runs VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
            """,
            [
                f"RUN-{uuid.uuid4().hex[:8].upper()}",
                consumer_group,
                totals["polled"],
                totals["inserted_clean"],
                totals["duplicates_skipped"],
                totals["late_events"],
                totals["dlq_routed"],
                duration_ms,
                eps,
                now_utc,
            ],
        )

        return {
            **totals,
            "duration_ms": duration_ms,
            "events_per_sec": eps,
        }
    finally:
        con.close()


def main() -> None:
    parser = argparse.ArgumentParser(description="Consume lead_events into DuckDB with DLQ & windows.")
    parser.add_argument("--broker-db", type=Path, default=DEFAULT_BROKER_PATH)
    parser.add_argument("--warehouse-db", type=Path, default=DEFAULT_WAREHOUSE_PATH)
    parser.add_argument("--group", default=DEFAULT_GROUP)
    parser.add_argument("--batch-size", type=int, default=300)
    parser.add_argument("--watermark-lag-min", type=int, default=5)
    args = parser.parse_args()

    broker = LocalEventBroker(db_path=args.broker_db)
    summary = consume_once(
        broker=broker,
        warehouse_path=args.warehouse_db,
        consumer_group=args.group,
        batch_size=args.batch_size,
        watermark_lag_minutes=args.watermark_lag_min,
    )

    print("\n=== STREAM CONSUMER RUN SUMMARY ===")
    for k, v in summary.items():
        print(f"  {k:<24} {v}")

    print("\n=== POST-CONSUME PARTITION LAG ===")
    print(f"  {'partition':>9} {'messages':>10} {'latest_off':>12} {'committed':>11} {'lag':>6}")
    for row in broker.topic_stats(TOPIC_NAME, consumer_group=args.group):
        print(
            f"  {row['partition']:>9} {row['messages']:>10} {row['latest_offset']:>12} "
            f"{row['committed_offset']:>11} {row['lag']:>6}"
        )
    print()


if __name__ == "__main__":
    main()
