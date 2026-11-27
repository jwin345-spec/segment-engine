"""Schema. SQLite by default, PostgreSQL via the database URL.

All timestamps are naive UTC (see :func:`segment_engine.clock.to_naive_utc`).
"""

from __future__ import annotations

from datetime import date, datetime
from typing import Any

from sqlalchemy import (
    JSON,
    Boolean,
    Date,
    Float,
    Index,
    Integer,
    String,
    Text,
    event,
)
from sqlalchemy.engine import Connection
from sqlalchemy.engine.interfaces import DBAPIConnection
from sqlalchemy.ext.asyncio import (
    AsyncEngine,
    AsyncSession,
    async_sessionmaker,
    create_async_engine,
)
from sqlalchemy.orm import DeclarativeBase, Mapped, mapped_column
from sqlalchemy.pool import ConnectionPoolEntry


class Base(DeclarativeBase):
    type_annotation_map = {dict[str, Any]: JSON, list[Any]: JSON}  # noqa: RUF012


class Segment(Base):
    """A stored definition. Definitions are immutable: create a new segment to change one."""

    __tablename__ = "segments"

    id: Mapped[str] = mapped_column(String(64), primary_key=True)
    name: Mapped[str] = mapped_column(String(200))
    definition: Mapped[dict[str, Any]]
    created_at: Mapped[datetime]
    backfilled_at: Mapped[datetime | None]


class Customer(Base):
    __tablename__ = "customers"

    id: Mapped[str] = mapped_column(String(128), primary_key=True)
    attributes: Mapped[dict[str, Any]] = mapped_column(default=dict)
    # Event time of the write that set each top-level attribute, as ISO strings. Used for
    # last-write-wins by event time, so a late, older event cannot overwrite newer data.
    attribute_times: Mapped[dict[str, Any]] = mapped_column(default=dict)
    created_at: Mapped[datetime]
    updated_at: Mapped[datetime]


class Event(Base):
    """Every accepted event. The primary key is the caller's event id: the dedupe record."""

    __tablename__ = "events"
    __table_args__ = (Index("ix_events_customer", "customer_id", "occurred_at"),)

    id: Mapped[str] = mapped_column(String(128), primary_key=True)
    customer_id: Mapped[str] = mapped_column(String(128))
    type: Mapped[str] = mapped_column(String(100))
    occurred_at: Mapped[datetime]
    received_at: Mapped[datetime]
    properties: Mapped[dict[str, Any]] = mapped_column(default=dict)
    traits: Mapped[dict[str, Any]] = mapped_column(default=dict)


class AggregateBucket(Base):
    """Per-customer, per-day rollup of one event type.

    ``field == ""`` holds the plain event count. Any other ``field`` holds the count and sum
    of that numeric property. Windowed conditions read at most ``within_days`` rows instead
    of scanning event history.
    """

    __tablename__ = "aggregate_buckets"
    __table_args__ = (Index("ix_aggregate_buckets_day", "day"),)

    customer_id: Mapped[str] = mapped_column(String(128), primary_key=True)
    event_type: Mapped[str] = mapped_column(String(100), primary_key=True)
    field: Mapped[str] = mapped_column(String(100), primary_key=True)
    day: Mapped[date] = mapped_column(Date, primary_key=True)
    count: Mapped[int] = mapped_column(Integer, default=0)
    total: Mapped[float] = mapped_column(Float, default=0.0)


class Membership(Base):
    """Evaluation state of one customer for one segment.

    A row exists while the customer is a member, or while a re-evaluation is scheduled
    (``next_evaluation_at``) because a window they are in can expire, or start to qualify
    them, without any new event.
    """

    __tablename__ = "memberships"
    __table_args__ = (
        Index("ix_memberships_members", "segment_id", "is_member", "customer_id"),
        Index("ix_memberships_customer", "customer_id"),
        Index("ix_memberships_due", "next_evaluation_at"),
    )

    segment_id: Mapped[str] = mapped_column(String(64), primary_key=True)
    customer_id: Mapped[str] = mapped_column(String(128), primary_key=True)
    is_member: Mapped[bool] = mapped_column(Boolean)
    entered_at: Mapped[datetime | None]
    next_evaluation_at: Mapped[datetime | None]
    updated_at: Mapped[datetime]


class OutboxStatus:
    PENDING = "pending"
    DELIVERED = "delivered"
    DEAD = "dead"


class OutboxMessage(Base):
    """An enter/exit notification, written in the same transaction as the membership change."""

    __tablename__ = "outbox"
    __table_args__ = (
        Index("ix_outbox_ready", "status", "next_attempt_at"),
        Index("ix_outbox_key", "segment_id", "customer_id", "status"),
    )

    # Autoincrement id gives a total order, which delivery uses to keep enter/exit for the
    # same customer and segment in order.
    id: Mapped[int] = mapped_column(Integer, primary_key=True, autoincrement=True)
    message_id: Mapped[str] = mapped_column(String(36), unique=True)
    kind: Mapped[str] = mapped_column(String(32))  # segment.entered | segment.exited
    segment_id: Mapped[str] = mapped_column(String(64))
    customer_id: Mapped[str] = mapped_column(String(128))
    payload: Mapped[dict[str, Any]]
    status: Mapped[str] = mapped_column(String(16), default=OutboxStatus.PENDING)
    attempts: Mapped[int] = mapped_column(Integer, default=0)
    delivered_targets: Mapped[list[Any]] = mapped_column(default=list)
    last_error: Mapped[str | None] = mapped_column(Text)
    created_at: Mapped[datetime]
    next_attempt_at: Mapped[datetime]
    locked_until: Mapped[datetime | None]
    delivered_at: Mapped[datetime | None]


def make_engine(url: str) -> AsyncEngine:
    if url.startswith("sqlite"):
        engine = create_async_engine(url, connect_args={"timeout": 30})

        @event.listens_for(engine.sync_engine, "connect")
        def _sqlite_connect(conn: DBAPIConnection, _record: ConnectionPoolEntry) -> None:
            # Let SQLAlchemy, not the driver, issue BEGIN (see _sqlite_begin).
            conn.isolation_level = None
            cursor = conn.cursor()
            cursor.execute("PRAGMA journal_mode=WAL")
            cursor.execute("PRAGMA busy_timeout=30000")
            cursor.close()

        @event.listens_for(engine.sync_engine, "begin")
        def _sqlite_begin(conn: Connection) -> None:
            # Take the write lock up front. A deferred transaction that reads, then writes
            # after another connection committed, fails with SQLITE_BUSY instead of waiting.
            conn.exec_driver_sql("BEGIN IMMEDIATE")

        return engine
    return create_async_engine(url, pool_pre_ping=True)


def make_sessionmaker(engine: AsyncEngine) -> async_sessionmaker[AsyncSession]:
    return async_sessionmaker(engine, expire_on_commit=False)


async def create_schema(engine: AsyncEngine) -> None:
    async with engine.begin() as conn:
        await conn.run_sync(Base.metadata.create_all)
