"""Simulated real-time B2B lead & clickstream event producer.

Publishes realistic buyer-intent events into partitioned topic 'lead_events' with deliberate
real-world streaming hazards:
  - Duplicate event deliveries (simulates at-least-once producer retries)
  - Out-of-order / late-arriving events (5–20 minutes old)
  - Schema contract violations (negative deal estimate, bad domain, missing timezone)
  - Malformed raw JSON payloads
"""

from __future__ import annotations

import argparse
import json
import random
import sys
import uuid
from datetime import datetime, timedelta, timezone
from pathlib import Path

from src.broker import DEFAULT_BROKER_PATH, LocalEventBroker

if hasattr(sys.stdout, "reconfigure"):
    sys.stdout.reconfigure(encoding="utf-8", errors="replace")

TOPIC_NAME = "lead_events"
DOMAINS = [
    "acme-fintech.io",
    "northstar-logistics.com",
    "bluepeak-saas.co",
    "medcore-health.org",
    "rapidretail.in",
    "cloudstack-dev.ai",
    "veritas-mfg.com",
    "eduprime.edu",
]
CHANNELS = ["organic", "paid_search", "linkedin", "outbound_email", "referral"]
EVENT_TYPES = [
    "page_view",
    "pricing_view",
    "demo_form_submit",
    "email_open",
    "email_click",
    "call_booked",
]
EVENT_WEIGHTS = [35, 22, 10, 15, 11, 7]
PAGE_PATHS = ["/", "/features", "/pricing", "/case-studies", "/book-demo", "/security"]


def build_event_stream(
    count: int = 500,
    seed: int = 42,
    base_time: datetime | None = None,
) -> tuple[list[tuple[str, str]], dict[str, int]]:
    """Build deterministic realistic events + streaming anomalies."""
    rng = random.Random(seed)
    now = base_time or datetime.now(timezone.utc)
    messages: list[tuple[str, str]] = []
    stats = {
        "valid_generated": 0,
        "duplicates_injected": 0,
        "late_events_injected": 0,
        "schema_errors_injected": 0,
        "malformed_json_injected": 0,
    }

    recent_valid: list[tuple[str, str]] = []
    for i in range(count):
        lead_num = rng.randint(1, max(25, count // 6))
        lead_id = f"LEAD-{lead_num:04d}"
        roll = rng.random()

        # 1. Malformed JSON (~2%)
        if roll < 0.02:
            messages.append((lead_id, f"{{broken_json event_seq={i}"))
            stats["malformed_json_injected"] += 1
            continue

        # 2. Schema contract violation (~4%)
        if roll < 0.06:
            bug = rng.choice(["negative_deal", "bad_domain", "unknown_event_type", "naive_ts"])
            bad_evt = {
                "event_id": f"EVT-BAD-{i:05d}",
                "lead_id": lead_id,
                "account_domain": "not a valid domain" if bug == "bad_domain" else rng.choice(DOMAINS),
                "event_type": "hack_event" if bug == "unknown_event_type" else "demo_form_submit",
                "channel": rng.choice(CHANNELS),
                "event_time_utc": (
                    now.replace(tzinfo=None).isoformat()
                    if bug == "naive_ts"
                    else (now - timedelta(seconds=rng.randint(0, 240))).isoformat()
                ),
                "page_path": "/pricing",
                "deal_estimate_usd": -5000.0 if bug == "negative_deal" else 12000.0,
                "campaign_id": f"CMP-{rng.randint(10, 25)}",
            }
            messages.append((lead_id, json.dumps(bad_evt)))
            stats["schema_errors_injected"] += 1
            continue

        # 3. Duplicate delivery (~4% replay of recent event)
        if roll < 0.10 and recent_valid:
            dup_key, dup_payload = rng.choice(recent_valid[-40:])
            messages.append((dup_key, dup_payload))
            stats["duplicates_injected"] += 1
            continue

        # 4. Normal or late-arriving event
        is_late = rng.random() < 0.07
        if is_late:
            # 6–20 minutes behind current clock -> tests watermarking!
            evt_dt = now - timedelta(minutes=rng.randint(6, 20), seconds=rng.randint(0, 59))
            stats["late_events_injected"] += 1
        else:
            # Spread across last 5 minutes for realistic 1-minute tumbling windows
            evt_dt = now - timedelta(seconds=rng.randint(0, 299))

        evt_type = rng.choices(EVENT_TYPES, weights=EVENT_WEIGHTS)[0]
        event_id = f"EVT-{uuid.uuid5(uuid.NAMESPACE_DNS, f'{seed}-{i}').hex[:12].upper()}"
        deal_est = (
            round(rng.uniform(2500, 95000), 2)
            if evt_type in ("demo_form_submit", "call_booked", "pricing_view")
            else None
        )
        payload_dict = {
            "event_id": event_id,
            "lead_id": lead_id,
            "account_domain": rng.choice(DOMAINS),
            "event_type": evt_type,
            "channel": rng.choice(CHANNELS),
            "event_time_utc": evt_dt.isoformat(),
            "page_path": rng.choice(PAGE_PATHS),
            "deal_estimate_usd": deal_est,
            "campaign_id": f"CMP-{rng.randint(10, 25)}",
        }
        pair = (lead_id, json.dumps(payload_dict))
        messages.append(pair)
        recent_valid.append(pair)
        stats["valid_generated"] += 1

    return messages, stats


def main() -> None:
    parser = argparse.ArgumentParser(description="Publish simulated B2B lead events to the broker.")
    parser.add_argument("--count", type=int, default=600, help="Number of events to publish.")
    parser.add_argument("--seed", type=int, default=42)
    parser.add_argument("--partitions", type=int, default=3)
    parser.add_argument("--broker-db", type=Path, default=DEFAULT_BROKER_PATH)
    args = parser.parse_args()

    broker = LocalEventBroker(db_path=args.broker_db, num_partitions=args.partitions)
    messages, stats = build_event_stream(count=args.count, seed=args.seed)
    published = broker.publish_batch(TOPIC_NAME, messages)

    print(f"\n=== PUBLISHED TO TOPIC '{TOPIC_NAME}' ({published} messages) ===")
    for k, v in stats.items():
        print(f"  {k:<28} {v:>6}")

    print("\n=== PARTITION DISTRIBUTION & LAG ===")
    print(f"  {'partition':>9} {'messages':>10} {'latest_off':>12} {'committed':>11} {'lag':>6}")
    for row in broker.topic_stats(TOPIC_NAME):
        print(
            f"  {row['partition']:>9} {row['messages']:>10} {row['latest_offset']:>12} "
            f"{row['committed_offset']:>11} {row['lag']:>6}"
        )
    print()


if __name__ == "__main__":
    main()
