"""Lightweight, durable, partitioned append-only event broker (SQLite WAL).

Implements core Kafka/Redpanda primitives locally with zero daemon RAM:
  - Partitioning by key hash (hash(lead_id) % num_partitions -> preserves per-lead order)
  - Monotonic partition offsets (0, 1, 2, ...)
  - Persistent consumer group offset commits (crash-safe resume / at-least-once delivery)
  - Read-only lag inspection (latest_offset - committed_offset)

Swap in Redis Streams or Redpanda behind the same publish/poll/commit interface in production.
"""

from __future__ import annotations

import hashlib
import sqlite3
from dataclasses import dataclass
from datetime import datetime, timezone
from pathlib import Path

DEFAULT_BROKER_PATH = Path(__file__).resolve().parent.parent / "data" / "broker.db"


@dataclass(frozen=True)
class BrokerMessage:
    topic: str
    partition: int
    offset: int
    message_key: str
    payload: str
    published_at_utc: str


class LocalEventBroker:
    """Durable, partitioned append-only topic log backed by SQLite WAL mode."""

    def __init__(self, db_path: Path = DEFAULT_BROKER_PATH, num_partitions: int = 3) -> None:
        if num_partitions < 1:
            raise ValueError("num_partitions must be >= 1")
        self.db_path = Path(db_path)
        self.num_partitions = num_partitions
        self.db_path.parent.mkdir(parents=True, exist_ok=True)
        self._init_schema()

    def _connect(self) -> sqlite3.Connection:
        con = sqlite3.connect(str(self.db_path), timeout=30.0)
        con.execute("PRAGMA journal_mode=WAL")
        con.execute("PRAGMA synchronous=NORMAL")
        return con

    def _init_schema(self) -> None:
        con = self._connect()
        try:
            con.execute(
                """
                CREATE TABLE IF NOT EXISTS topic_log (
                    topic TEXT NOT NULL,
                    partition INTEGER NOT NULL,
                    offset INTEGER NOT NULL,
                    message_key TEXT NOT NULL,
                    payload TEXT NOT NULL,
                    published_at_utc TEXT NOT NULL,
                    PRIMARY KEY (topic, partition, offset)
                )
                """
            )
            con.execute(
                """
                CREATE TABLE IF NOT EXISTS consumer_offsets (
                    consumer_group TEXT NOT NULL,
                    topic TEXT NOT NULL,
                    partition INTEGER NOT NULL,
                    committed_offset INTEGER NOT NULL,
                    updated_at_utc TEXT NOT NULL,
                    PRIMARY KEY (consumer_group, topic, partition)
                )
                """
            )
            con.commit()
        finally:
            con.close()

    def partition_for_key(self, key: str) -> int:
        """Deterministic partition assignment (preserves ordering per lead_id)."""
        digest = hashlib.md5(key.encode("utf-8")).hexdigest()
        return int(digest, 16) % self.num_partitions

    def publish_batch(self, topic: str, messages: list[tuple[str, str]]) -> int:
        """Append a batch of (message_key, raw_json_payload) atomically."""
        if not messages:
            return 0
        now_iso = datetime.now(timezone.utc).isoformat()
        con = self._connect()
        try:
            con.execute("BEGIN IMMEDIATE")
            next_offsets: dict[int, int] = {}
            rows_to_insert: list[tuple[str, int, int, str, str, str]] = []
            for key, payload in messages:
                part = self.partition_for_key(key)
                if part not in next_offsets:
                    row = con.execute(
                        "SELECT COALESCE(MAX(offset), -1) + 1 FROM topic_log WHERE topic = ? AND partition = ?",
                        (topic, part),
                    ).fetchone()
                    next_offsets[part] = int(row[0])
                offset = next_offsets[part]
                next_offsets[part] += 1
                rows_to_insert.append((topic, part, offset, key, payload, now_iso))

            con.executemany(
                """
                INSERT INTO topic_log (topic, partition, offset, message_key, payload, published_at_utc)
                VALUES (?, ?, ?, ?, ?, ?)
                """,
                rows_to_insert,
            )
            con.commit()
            return len(rows_to_insert)
        except Exception:
            con.rollback()
            raise
        finally:
            con.close()

    def get_committed_offset(self, consumer_group: str, topic: str, partition: int) -> int:
        con = self._connect()
        try:
            row = con.execute(
                """
                SELECT committed_offset
                FROM consumer_offsets
                WHERE consumer_group = ? AND topic = ? AND partition = ?
                """,
                (consumer_group, topic, partition),
            ).fetchone()
            return int(row[0]) if row else -1
        finally:
            con.close()

    def poll(
        self,
        topic: str,
        consumer_group: str,
        batch_size: int = 200,
    ) -> list[BrokerMessage]:
        """Fetch unread messages across all partitions after committed offsets."""
        con = self._connect()
        messages: list[BrokerMessage] = []
        try:
            for part in range(self.num_partitions):
                row = con.execute(
                    """
                    SELECT committed_offset
                    FROM consumer_offsets
                    WHERE consumer_group = ? AND topic = ? AND partition = ?
                    """,
                    (consumer_group, topic, part),
                ).fetchone()
                last_committed = int(row[0]) if row else -1

                fetched = con.execute(
                    """
                    SELECT topic, partition, offset, message_key, payload, published_at_utc
                    FROM topic_log
                    WHERE topic = ? AND partition = ? AND offset > ?
                    ORDER BY offset ASC
                    LIMIT ?
                    """,
                    (topic, part, last_committed, batch_size),
                ).fetchall()
                messages.extend(BrokerMessage(*r) for r in fetched)
        finally:
            con.close()
        return messages

    def commit_offsets(
        self,
        consumer_group: str,
        topic: str,
        partition_offsets: dict[int, int],
    ) -> None:
        if not partition_offsets:
            return
        now_iso = datetime.now(timezone.utc).isoformat()
        con = self._connect()
        try:
            con.executemany(
                """
                INSERT INTO consumer_offsets (consumer_group, topic, partition, committed_offset, updated_at_utc)
                VALUES (?, ?, ?, ?, ?)
                ON CONFLICT(consumer_group, topic, partition)
                DO UPDATE SET committed_offset = excluded.committed_offset,
                              updated_at_utc = excluded.updated_at_utc
                """,
                [(consumer_group, topic, p, off, now_iso) for p, off in partition_offsets.items()],
            )
            con.commit()
        finally:
            con.close()

    def topic_stats(self, topic: str, consumer_group: str = "lead_analytics_v1") -> list[dict]:
        """Return per-partition message count, latest offset, committed offset, and consumer lag."""
        con = self._connect()
        stats: list[dict] = []
        try:
            for part in range(self.num_partitions):
                cnt, max_off = con.execute(
                    "SELECT COUNT(*), COALESCE(MAX(offset), -1) FROM topic_log WHERE topic = ? AND partition = ?",
                    (topic, part),
                ).fetchone()
                row = con.execute(
                    """
                    SELECT committed_offset FROM consumer_offsets
                    WHERE consumer_group = ? AND topic = ? AND partition = ?
                    """,
                    (consumer_group, topic, part),
                ).fetchone()
                committed = int(row[0]) if row else -1
                stats.append(
                    {
                        "partition": part,
                        "messages": int(cnt),
                        "latest_offset": int(max_off),
                        "committed_offset": committed,
                        "lag": max(0, int(max_off) - committed),
                    }
                )
        finally:
            con.close()
        return stats
