"""Request and response models for the HTTP API."""

from __future__ import annotations

from datetime import UTC, datetime
from typing import Annotated, Any, Literal

from pydantic import (
    BaseModel,
    ConfigDict,
    Field,
    PlainSerializer,
    StringConstraints,
    field_validator,
)

from segment_engine.dsl import EventType

Id = Annotated[str, StringConstraints(min_length=1, max_length=128)]
TraitKey = Annotated[str, StringConstraints(pattern=r"^[A-Za-z_][A-Za-z0-9_]*$", max_length=100)]

MAX_KEYS = 100

# Stored timestamps are naive UTC; say so on the way out ("2026-03-10T12:00:00Z").
UtcDatetime = Annotated[
    datetime,
    PlainSerializer(
        lambda v: v.replace(tzinfo=UTC).isoformat().replace("+00:00", "Z"), return_type=str
    ),
]


class EventIn(BaseModel):
    """One customer event.

    ``id`` is the idempotency key: a second event with the same id is a no-op.
    ``occurred_at`` is when it happened (defaults to when it was received); windows and
    attribute ordering use it, so events may arrive late or out of order.
    ``traits`` upserts top-level profile attributes; ``null`` removes one.
    """

    model_config = ConfigDict(extra="forbid")

    id: Id
    customer_id: Id
    type: EventType
    occurred_at: datetime | None = None
    properties: dict[str, Any] = Field(default_factory=dict)
    traits: dict[TraitKey, Any] = Field(default_factory=dict)

    @field_validator("properties", "traits")
    @classmethod
    def _limit_keys(cls, value: dict[str, Any]) -> dict[str, Any]:
        if len(value) > MAX_KEYS:
            raise ValueError(f"at most {MAX_KEYS} keys")
        return value


class EventBatch(BaseModel):
    model_config = ConfigDict(extra="forbid")

    events: list[EventIn] = Field(min_length=1, max_length=500)


class MembershipChangeOut(BaseModel):
    segment_id: str
    change: Literal["entered", "exited"]


class IngestResultOut(BaseModel):
    id: str
    status: Literal["accepted", "duplicate", "rejected"]
    error: str | None = None
    changes: list[MembershipChangeOut] = Field(default_factory=list)


class IngestResponse(BaseModel):
    accepted: int
    duplicates: int
    rejected: int
    results: list[IngestResultOut]


class SegmentOut(BaseModel):
    id: str
    name: str
    description: str | None
    condition: dict[str, Any]
    created_at: UtcDatetime
    backfilled_at: UtcDatetime | None


class CustomerSegmentOut(BaseModel):
    segment_id: str
    entered_at: UtcDatetime | None


class CustomerSegmentsOut(BaseModel):
    customer_id: str
    segments: list[CustomerSegmentOut]


class MemberOut(BaseModel):
    customer_id: str
    entered_at: UtcDatetime | None


class MembersPage(BaseModel):
    segment_id: str
    items: list[MemberOut]
    next_cursor: str | None
