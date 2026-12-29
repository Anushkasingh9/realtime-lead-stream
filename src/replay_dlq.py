"""Inspect and replay Dead-Letter Queue (DLQ) events back onto the broker topic."""

from __future__ import annotations

import argparse
import sys
from pathlib import Path

import duckdb

from src.broker import DEFAULT_BROKER_PATH, LocalEventBroker
from src.consumer import DEFAULT_WAREHOUSE_PATH, TOPIC_NAME

if hasattr(sys.stdout, "reconfigure"):
    sys.stdout.reconfigure(encoding="utf-8", errors="replace")


def inspect_dlq(warehouse_path: Path = DEFAULT_WAREHOUSE_PATH) -> None:
    if not warehouse_path.exists():
        raise FileNotFoundError("Warehouse not found. Run: python -m src.consumer")

    con = duckdb.connect(str(warehouse_path), read_only=True)
    try:
        print("\n=== DEAD-LETTER QUEUE (dlq_events) BREAKDOWN ===")
        rows = con.execute(
            """
            SELECT error_category, replayed, COUNT(*)
            FROM dlq_events
            GROUP BY 1, 2
            ORDER BY 3 DESC
            """
        ).fetchall()
        if not rows:
            print("  (empty)")
        else:
            print(f"  {'error_category':<38} {'replayed':<10} {'count':>6}")
            for cat, replayed, cnt in rows:
                print(f"  {cat:<38} {str(replayed):<10} {cnt:>6}")

        print("\n=== SAMPLE DLQ PAYLOADS ===")
        samples = con.execute(
            """
            SELECT dlq_id, error_category, error_detail
            FROM dlq_events
            LIMIT 5
            """
        ).fetchall()
        for dlq_id, cat, detail in samples:
            print(f"  {dlq_id} | {cat:<34} | {detail}")
        print()
    finally:
        con.close()


def replay_dlq(
    broker_path: Path = DEFAULT_BROKER_PATH,
    warehouse_path: Path = DEFAULT_WAREHOUSE_PATH,
    category: str | None = None,
    dry_run: bool = False,
) -> int:
    con = duckdb.connect(str(warehouse_path))
    try:
        where_sql = "WHERE NOT replayed"
        params: list[str] = []
        if category:
            where_sql += " AND error_category = ?"
            params.append(category)

        rows = con.execute(
            f"SELECT dlq_id, message_key, raw_payload FROM dlq_events {where_sql}",
            params,
        ).fetchall()

        if not rows:
            print("No un-replayed DLQ records matched.")
            return 0

        if dry_run:
            print(f"[DRY RUN] Would replay {len(rows)} DLQ record(s) back to '{TOPIC_NAME}'.")
            return len(rows)

        broker = LocalEventBroker(db_path=broker_path)
        broker.publish_batch(TOPIC_NAME, [(key, payload) for _, key, payload in rows])
        dlq_ids = [(r[0],) for r in rows]
        con.executemany("UPDATE dlq_events SET replayed = TRUE WHERE dlq_id = ?", dlq_ids)
        print(f"Replayed {len(rows)} DLQ record(s) to '{TOPIC_NAME}' and marked replayed=TRUE.")
        return len(rows)
    finally:
        con.close()


def main() -> None:
    parser = argparse.ArgumentParser(description="Inspect or replay DLQ records.")
    parser.add_argument("--action", choices=["inspect", "replay"], default="inspect")
    parser.add_argument("--category", help="Filter replay by error_category.")
    parser.add_argument("--dry-run", action="store_true")
    parser.add_argument("--broker-db", type=Path, default=DEFAULT_BROKER_PATH)
    parser.add_argument("--warehouse-db", type=Path, default=DEFAULT_WAREHOUSE_PATH)
    args = parser.parse_args()

    if args.action == "inspect":
        inspect_dlq(args.warehouse_db)
    else:
        replay_dlq(args.broker_db, args.warehouse_db, category=args.category, dry_run=args.dry_run)


if __name__ == "__main__":
    main()
