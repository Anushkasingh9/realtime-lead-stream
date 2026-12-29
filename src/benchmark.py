"""Benchmark real end-to-end streaming throughput (publish + consume + DuckDB sink).

Runs in an isolated temporary directory so it never modifies data/broker.db or data/stream_dw.duckdb.
"""

from __future__ import annotations

import sys
import tempfile
import time
from pathlib import Path

from src.broker import LocalEventBroker
from src.consumer import TOPIC_NAME, consume_once
from src.producer import build_event_stream

if hasattr(sys.stdout, "reconfigure"):
    sys.stdout.reconfigure(encoding="utf-8", errors="replace")


def run_benchmark(sizes: tuple[int, ...] = (500, 1500, 3000)) -> None:
    print("\n=== REAL-TIME STREAM PIPELINE BENCHMARK ===")
    print(
        f"  {'events':>7} {'pub_ms':>9} {'pub_eps':>10} {'con_ms':>9} "
        f"{'con_eps':>10} {'clean':>7} {'dupes':>6} {'dlq':>5}"
    )
    print("  " + "-" * 72)

    with tempfile.TemporaryDirectory() as tmp:
        tmp_dir = Path(tmp)
        for idx, count in enumerate(sizes, start=1):
            broker = LocalEventBroker(db_path=tmp_dir / f"broker_{idx}.db", num_partitions=3)
            dw_path = tmp_dir / f"dw_{idx}.duckdb"
            messages, _ = build_event_stream(count=count, seed=100 + idx)

            t_pub = time.perf_counter()
            broker.publish_batch(TOPIC_NAME, messages)
            pub_ms = (time.perf_counter() - t_pub) * 1000.0
            pub_eps = count / (pub_ms / 1000.0) if pub_ms > 0 else 0.0

            summary = consume_once(broker, warehouse_path=dw_path, batch_size=500)
            print(
                f"  {count:>7} {pub_ms:>9.1f} {pub_eps:>10.1f} {summary['duration_ms']:>9.1f} "
                f"{summary['events_per_sec']:>10.1f} {summary['inserted_clean']:>7} "
                f"{summary['duplicates_skipped']:>6} {summary['dlq_routed']:>5}"
            )
    print()


if __name__ == "__main__":
    run_benchmark()
