"""Pydantic v2 event contracts for real-time B2B lead & clickstream events.

Demonstrates strict schema-on-write validation before events enter analytics tables.
Invalid events fail validation with structured reasons and route to the Dead-Letter Queue (DLQ).
"""

from __future__ import annotations

from datetime import datetime
from typing import Literal

from pydantic import BaseModel, Field, field_validator

EventType = Literal[
    "page_view",
    "pricing_view",
    "demo_form_submit",
    "email_open",
    "email_click",
    "call_booked",
]

Channel = Literal["organic", "paid_search", "linkedin", "outbound_email", "referral"]


class LeadEvent(BaseModel):
    """Canonical validated schema for a single lead/clickstream event."""

    event_id: str = Field(..., min_length=4, max_length=64)
    lead_id: str = Field(..., min_length=4, max_length=32)
    account_domain: str = Field(..., min_length=3, max_length=120)
    event_type: EventType
    channel: Channel
    event_time_utc: datetime
    page_path: str | None = None
    deal_estimate_usd: float | None = Field(default=None, ge=0.0, le=5_000_000.0)
    campaign_id: str | None = None

    @field_validator("account_domain")
    @classmethod
    def normalize_domain(cls, value: str) -> str:
        cleaned = value.strip().lower()
        if "." not in cleaned or " " in cleaned:
            raise ValueError(f"invalid account_domain: {value!r}")
        return cleaned

    @field_validator("event_time_utc")
    @classmethod
    def require_timezone(cls, value: datetime) -> datetime:
        if value.tzinfo is None:
            raise ValueError("event_time_utc must include timezone info (UTC)")
        return value
