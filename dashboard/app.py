"""Live Real-Time Lead Event Streaming Ops & Funnel Dashboard (Streamlit + Plotly)."""

from __future__ import annotations

import sys
import threading
import time
from pathlib import Path

import duckdb
import pandas as pd
import plotly.express as px
import streamlit as st

PROJECT_ROOT = Path(__file__).resolve().parent.parent
if str(PROJECT_ROOT) not in sys.path:
    sys.path.insert(0, str(PROJECT_ROOT))

from src.broker import DEFAULT_BROKER_PATH, LocalEventBroker
from src.consumer import DEFAULT_GROUP, DEFAULT_WAREHOUSE_PATH, TOPIC_NAME, consume_once
from src.producer import build_event_stream

st.set_page_config(
    page_title="Real-Time Lead Event Stream Monitor",
    page_icon="⚡",
    layout="wide",
)


@st.cache_resource
def _bootstrap_lock() -> threading.Lock:
    return threading.Lock()


def _stream_ready() -> bool:
    if not DEFAULT_BROKER_PATH.exists() or not DEFAULT_WAREHOUSE_PATH.exists():
        return False
    con = duckdb.connect(str(DEFAULT_WAREHOUSE_PATH), read_only=True)
    try:
        con.execute("SELECT 1 FROM events_clean LIMIT 1")
        return True
    except duckdb.Error:
        return False
    finally:
        con.close()


def ensure_initial_stream() -> None:
    """Thread-safe auto-bootstrap for fresh cloud deploys (e.g. Streamlit Cloud)."""
    if _stream_ready():
        return
    with _bootstrap_lock():
        if _stream_ready():
            return
        with st.spinner("Bootstrapping partitioned broker & initial 600-event stream..."):
            broker = LocalEventBroker(db_path=DEFAULT_BROKER_PATH, num_partitions=3)
            messages, _ = build_event_stream(count=600, seed=42)
            broker.publish_batch(TOPIC_NAME, messages)
            consume_once(broker, warehouse_path=DEFAULT_WAREHOUSE_PATH)


def query_df(sql: str) -> pd.DataFrame:
    con = duckdb.connect(str(DEFAULT_WAREHOUSE_PATH), read_only=True)
    try:
        return con.execute(sql).df()
    finally:
        con.close()


def main() -> None:
    ensure_initial_stream()

    with st.sidebar:
        st.header("Live Stream Simulator")
        st.write("Push a fresh micro-batch through the partitioned broker, validator, and DuckDB sink.")
        if st.button("Publish & Consume +200 Events", width="stretch"):
            broker = LocalEventBroker(db_path=DEFAULT_BROKER_PATH, num_partitions=3)
            batch_seed = int(time.time()) % 100_000
            messages, _ = build_event_stream(count=200, seed=batch_seed)
            broker.publish_batch(TOPIC_NAME, messages)
            summary = consume_once(broker, warehouse_path=DEFAULT_WAREHOUSE_PATH)
            st.success(
                f"Processed {summary['polled']} events → "
                f"{summary['inserted_clean']} clean, "
                f"{summary['duplicates_skipped']} dupes skipped, "
                f"{summary['dlq_routed']} DLQ."
            )
            st.rerun()

    st.title("Real-Time Lead Event Streaming Monitor")
    st.caption(
        "Partitioned WAL Broker (`lead_events`) · Pydantic v2 Schema Validation · "
        "5m Watermarking · 1m Tumbling Windows · Dead-Letter Queue"
    )

    tab_funnel, tab_ops, tab_dlq = st.tabs(
        ["Buyer Intent & Funnel", "Broker & Stream Health", "Dead-Letter Queue (DLQ)"]
    )

    # ── TAB 1: CONVERSION FUNNEL & TUMBLING WINDOWS ──────────────────────────
    with tab_funnel:
        events_df = query_df("SELECT * FROM events_clean")
        windows_df = query_df(
            "SELECT * FROM window_metrics_1m ORDER BY window_start_utc ASC"
        )

        k1, k2, k3, k4 = st.columns(4)
        k1.metric("Clean Events", f"{len(events_df):,}")
        k2.metric("Unique Leads", f"{events_df['lead_id'].nunique():,}")
        k3.metric("Demo Submits", f"{int((events_df['event_type'] == 'demo_form_submit').sum()):,}")
        k4.metric("Calls Booked", f"{int((events_df['event_type'] == 'call_booked').sum()):,}")

        c_left, c_right = st.columns(2)
        with c_left:
            type_df = (
                events_df.groupby("event_type", as_index=False)["event_id"]
                .count()
                .rename(columns={"event_id": "events"})
                .sort_values("events", ascending=False)
            )
            fig_type = px.bar(
                type_df,
                x="event_type",
                y="events",
                color="event_type",
                text_auto=True,
                title="Events by Buyer-Intent Stage",
            )
            fig_type.update_layout(showlegend=False, xaxis_title="", yaxis_title="Events")
            st.plotly_chart(fig_type, width="stretch")

        with c_right:
            if not windows_df.empty:
                fig_win = px.line(
                    windows_df,
                    x="window_start_utc",
                    y=["total_events", "late_events"],
                    markers=True,
                    title="1-Minute Tumbling Windows (Total vs Late Events)",
                )
                fig_win.update_layout(xaxis_title="Window Start (UTC)", yaxis_title="Events")
                st.plotly_chart(fig_win, width="stretch")

        chan_df = (
            events_df.groupby("channel", as_index=False)["event_id"]
            .count()
            .rename(columns={"event_id": "events"})
            .sort_values("events", ascending=False)
        )
        fig_chan = px.bar(
            chan_df,
            x="channel",
            y="events",
            text_auto=True,
            title="Traffic Volume by Acquisition Channel",
        )
        fig_chan.update_layout(xaxis_title="", yaxis_title="Events")
        st.plotly_chart(fig_chan, width="stretch")

    # ── TAB 2: BROKER PARTITIONS & CONSUMER HEALTH ───────────────────────────
    with tab_ops:
        broker = LocalEventBroker(db_path=DEFAULT_BROKER_PATH, num_partitions=3)
        part_df = pd.DataFrame(broker.topic_stats(TOPIC_NAME, consumer_group=DEFAULT_GROUP))
        runs_df = query_df("SELECT * FROM consumer_runs ORDER BY ran_at_utc DESC LIMIT 20")

        total_lag = int(part_df["lag"].sum())
        latest_eps = float(runs_df["events_per_sec"].iloc[0]) if not runs_df.empty else 0.0
        late_total = int(runs_df["late_events"].sum()) if not runs_df.empty else 0
        dupe_total = int(runs_df["duplicates_skipped"].sum()) if not runs_df.empty else 0

        m1, m2, m3, m4 = st.columns(4)
        m1.metric("Total Consumer Lag", f"{total_lag:,}")
        m2.metric("Latest Throughput", f"{latest_eps:,.1f} evt/s")
        m3.metric("Duplicates Absorbed", f"{dupe_total:,}")
        m4.metric("Late Events Flagged", f"{late_total:,}")

        col_p1, col_p2 = st.columns(2)
        with col_p1:
            fig_part = px.bar(
                part_df,
                x="partition",
                y="messages",
                text_auto=True,
                title="Partition Message Distribution (md5(lead_id) % 3)",
            )
            fig_part.update_xaxes(type="category")
            st.plotly_chart(fig_part, width="stretch")

        with col_p2:
            late_df = query_df("SELECT lateness_sec FROM events_clean WHERE is_late")
            if late_df.empty:
                st.info("No late events recorded yet.")
            else:
                fig_late = px.histogram(
                    late_df,
                    x="lateness_sec",
                    nbins=15,
                    title="Late-Event Lateness Distribution (sec past watermark)",
                )
                st.plotly_chart(fig_late, width="stretch")

        st.markdown("**Partition Offset Ledger**")
        st.dataframe(part_df, width="stretch", hide_index=True)

        st.markdown("**Consumer Run History (`consumer_runs`)**")
        st.dataframe(runs_df, width="stretch", hide_index=True)

    # ── TAB 3: DEAD-LETTER QUEUE ─────────────────────────────────────────────
    with tab_dlq:
        dlq_df = query_df(
            """
            SELECT dlq_id, broker_partition, broker_offset, error_category, error_detail, replayed, failed_at_utc, raw_payload
            FROM dlq_events
            ORDER BY failed_at_utc DESC
            """
        )
        if dlq_df.empty:
            st.success("DLQ is empty — zero poisoned messages!")
        else:
            cats = sorted(dlq_df["error_category"].unique().tolist())
            sel_cats = st.multiselect("Filter by Error Category", cats, default=cats)
            dlq_view = dlq_df[dlq_df["error_category"].isin(sel_cats)]

            cat_counts = (
                dlq_view.groupby("error_category", as_index=False)["dlq_id"]
                .count()
                .rename(columns={"dlq_id": "count"})
                .sort_values("count", ascending=True)
            )
            fig_dlq = px.bar(
                cat_counts,
                x="count",
                y="error_category",
                orientation="h",
                text_auto=True,
                title="DLQ Messages by Validation Failure Category",
            )
            st.plotly_chart(fig_dlq, width="stretch")
            st.dataframe(dlq_view, width="stretch", hide_index=True)


if __name__ == "__main__":
    main()
