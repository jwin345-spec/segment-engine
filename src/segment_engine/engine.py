"""Ingestion, incremental evaluation, time-based re-evaluation and backfill.

Every write path ends in :meth:`SegmentEngine._reevaluate`, which compares fresh results
with stored memberships and, in the same transaction, writes the membership rows and one
outbox row per enter/exit. Either all of that commits or none of it does.

Concurrency: all writes for a customer happen while holding that customer's row lock
(``SELECT ... FOR UPDATE`` on PostgreSQL). SQLite has a single writer anyway, so there a
process-wide lock serializes write transactions instead.
"""

from __future__ import annotations

import asyncio
import logging
import math
import uuid
from collections import defaultdict
from collections.abc import AsyncIterator, Iterable, Mapping, Sequence
from contextlib import asynccontextmanager
from dataclasses import dataclass, field
from datetime import date, datetime, timedelta
from typing import Any, Literal

from sqlalchemy import delete, select, update
from sqlalchemy.exc import IntegrityError
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from segment_engine.clock import Clock, to_naive_utc
from segment_engine.config import Settings
from segment_engine.db import (
    AggregateBucket,
    Customer,
    Event,
    Membership,
    OutboxMessage,
    OutboxStatus,
    Segment,
)
from segment_engine.dsl import MAX_WINDOW_DAYS, SegmentDefinition
from segment_engine.evaluator import COUNT_FIELD, AggregateView, Bucket, CompiledSegment
from segment_engine.evaluator import compile_segment as compile_definition
from segment_engine.registry import SegmentRegistry
from segment_engine.schemas import EventIn

log = logging.getLogger(__name__)

Change = Literal["entered", "exited"]
TriggerKind = Literal["event", "schedule", "backfill"]


class SegmentExistsError(Exception):
    pass


class UnknownSegmentError(Exception):
    pass


@dataclass(frozen=True, slots=True)
class Trigger:
    kind: TriggerKind
    event_id: str | None = None

    def to_json(self) -> dict[str, Any]:
        out: dict[str, Any] = {"kind": self.kind}
        if self.event_id is not None:
            out["event_id"] = self.event_id
        return out


@dataclass(frozen=True, slots=True)
class MembershipChange:
    segment_id: str
    customer_id: str
    change: Change


@dataclass(slots=True)
class IngestResult:
    id: str
    status: Literal["accepted", "duplicate", "rejected"]
    error: str | None = None
    changes: list[MembershipChange] = field(default_factory=list)


@dataclass(frozen=True, slots=True)
class BackfillResult:
    segment_id: str
    evaluated: int
    entered: int
    exited: int


def iso(value: datetime) -> str:
    return value.isoformat(timespec="milliseconds") + "Z"


class SegmentEngine:
    def __init__(
        self,
        sessions: async_sessionmaker[AsyncSession],
        registry: SegmentRegistry,
        clock: Clock,
        settings: Settings,
    ) -> None:
        self.sessions = sessions
        self.registry = registry
        self.clock = clock
        self.settings = settings
        bind = sessions.kw.get("bind")
        is_sqlite = bind is not None and bind.dialect.name == "sqlite"
        self._sqlite_lock = asyncio.Lock() if is_sqlite else None

    @asynccontextmanager
    async def write(self) -> AsyncIterator[AsyncSession]:
        """A write transaction (serialized on SQLite)."""
        if self._sqlite_lock is None:
            async with self.sessions.begin() as session:
                yield session
        else:
            async with self._sqlite_lock, self.sessions.begin() as session:
                yield session

    # -- segments -------------------------------------------------------------------------

    async def create_segment(self, definition: SegmentDefinition) -> Segment:
        compiled = compile_definition(definition)
        row = Segment(
            id=definition.id,
            name=definition.name,
            definition=definition.to_json(),
            created_at=self.clock.now(),
            backfilled_at=None,
        )
        try:
            async with self.write() as session:
                if await session.get(Segment, definition.id) is not None:
                    raise SegmentExistsError(definition.id)
                session.add(row)
        except IntegrityError as exc:
            raise SegmentExistsError(definition.id) from exc
        self.registry.add(compiled)
        return row

    async def sync_registry(self) -> None:
        async with self.sessions() as session:
            await self.registry.sync(session)

    # -- ingestion ------------------------------------------------------------------------

    async def ingest(self, events: Sequence[EventIn]) -> list[IngestResult]:
        """Process events one transaction each, oldest event time first.

        Results come back in request order. Ordering by event time within a batch only
        reduces churn (fewer enter/exit flips); correctness does not depend on arrival order.
        """
        await self.sync_registry()
        now = self.clock.now()
        order = sorted(range(len(events)), key=lambda i: _event_time(events[i]) or now)
        results: dict[int, IngestResult] = {}
        for i in order:
            results[i] = await self.ingest_one(events[i])
        return [results[i] for i in range(len(events))]

    async def ingest_one(self, event: EventIn) -> IngestResult:
        now = self.clock.now()
        occurred = _event_time(event) or now
        skew = timedelta(seconds=self.settings.max_clock_skew_seconds)
        if occurred > now + skew:
            return IngestResult(event.id, "rejected", error="occurred_at is too far in the future")
        # A retry resolves the two races a unique constraint can catch: the same event id
        # inserted concurrently (-> duplicate) and a first event for a new customer arriving
        # twice at once (-> the second attempt finds the customer row).
        for attempt in range(3):
            try:
                return await self._ingest_tx(event, occurred, now)
            except IntegrityError:
                if attempt == 2:
                    raise
                log.debug("integrity conflict ingesting %s, retrying", event.id)
        raise AssertionError("unreachable")

    async def _ingest_tx(self, event: EventIn, occurred: datetime, now: datetime) -> IngestResult:
        async with self.write() as session:
            if await session.get(Event, event.id) is not None:
                return IngestResult(event.id, "duplicate")
            customer, is_new = await self._lock_customer(session, event.customer_id, now)
            session.add(
                Event(
                    id=event.id,
                    customer_id=event.customer_id,
                    type=event.type,
                    occurred_at=occurred,
                    received_at=now,
                    properties=event.properties,
                    traits=event.traits,
                )
            )
            await session.flush()
            changed = _apply_traits(customer, event.traits, occurred, now)
            # Bucket by event time, but never into a future day the windows can't see yet.
            await _add_to_buckets(
                session, customer.id, event.type, min(occurred, now).date(), event.properties
            )
            # A new customer can match segments no event mentions (e.g. "not exists email"),
            # so its first event evaluates everything.
            segments = (
                self.registry.all() if is_new else self.registry.affected_by(event.type, changed)
            )
            changes = await self._reevaluate(
                session, customer, segments, now, Trigger("event", event.id), notify=True
            )
        return IngestResult(event.id, "accepted", changes=changes)

    async def _lock_customer(
        self, session: AsyncSession, customer_id: str, now: datetime
    ) -> tuple[Customer, bool]:
        found = await _lock_existing(session, customer_id)
        if found is not None:
            return found, False
        customer = Customer(
            id=customer_id, attributes={}, attribute_times={}, created_at=now, updated_at=now
        )
        session.add(customer)
        await session.flush()
        return customer, True

    # -- evaluation -----------------------------------------------------------------------

    async def _reevaluate(
        self,
        session: AsyncSession,
        customer: Customer,
        segments: Sequence[CompiledSegment],
        now: datetime,
        trigger: Trigger,
        *,
        notify: bool,
    ) -> list[MembershipChange]:
        if not segments:
            return []
        aggregates = await _load_aggregates(session, customer.id, segments, now.date())
        rows = await session.execute(
            select(Membership).where(
                Membership.customer_id == customer.id,
                Membership.segment_id.in_([s.id for s in segments]),
            )
        )
        existing = {m.segment_id: m for m in rows.scalars()}

        changes: list[MembershipChange] = []
        for segment in segments:
            result = segment.evaluate(customer.attributes, aggregates, now)
            row = existing.get(segment.id)
            was_member = row is not None and row.is_member
            change: Change | None = None
            if result.member and not was_member:
                change = "entered"
            elif was_member and not result.member:
                change = "exited"

            if result.member or result.next_evaluation_at is not None:
                if row is None:
                    row = Membership(segment_id=segment.id, customer_id=customer.id)
                    session.add(row)
                row.is_member = result.member
                row.next_evaluation_at = result.next_evaluation_at
                row.updated_at = now
                if change == "entered":
                    row.entered_at = now
                elif not result.member:
                    row.entered_at = None
            elif row is not None:
                await session.delete(row)

            if change is not None:
                changes.append(MembershipChange(segment.id, customer.id, change))
                if notify:
                    session.add(_outbox_message(segment.id, customer.id, change, now, trigger))
        return changes

    # -- time-based re-evaluation ---------------------------------------------------------

    async def sweep(self, limit: int | None = None) -> int:
        """Re-evaluate memberships whose ``next_evaluation_at`` has passed.

        Returns the number of customers re-evaluated. Callers loop while it returns
        ``limit``.
        """
        await self.sync_registry()
        now = self.clock.now()
        async with self.sessions() as session:
            due = await session.execute(
                select(Membership.customer_id)
                .where(Membership.next_evaluation_at <= now)
                .distinct()
                .order_by(Membership.customer_id)
                .limit(limit or self.settings.sweep_batch_size)
            )
            customer_ids = list(due.scalars())

        for customer_id in customer_ids:
            async with self.write() as session:
                customer = await _lock_existing(session, customer_id)
                if customer is None:
                    continue
                # Re-read under the lock: an event may have re-evaluated these already.
                ids = await session.execute(
                    select(Membership.segment_id).where(
                        Membership.customer_id == customer_id,
                        Membership.next_evaluation_at <= now,
                    )
                )
                segments = [s for i in ids.scalars() if (s := self.registry.get(i)) is not None]
                await self._reevaluate(
                    session, customer, segments, now, Trigger("schedule"), notify=True
                )
        await self.prune(now)
        return len(customer_ids)

    async def prune(self, now: datetime) -> None:
        """Drop buckets older than the longest window any segment may use."""
        cutoff = now.date() - timedelta(days=MAX_WINDOW_DAYS)
        async with self.write() as session:
            await session.execute(delete(AggregateBucket).where(AggregateBucket.day < cutoff))

    # -- backfill -------------------------------------------------------------------------

    async def backfill(
        self, segment_id: str, *, notify: bool = True, batch_size: int = 500
    ) -> BackfillResult:
        """Evaluate one segment for every existing customer.

        Runs customer by customer (each in its own short transaction, under the customer's
        lock), so it can run next to live ingestion. Re-running it is safe: customers whose
        membership is already correct produce no changes.
        """
        await self.sync_registry()
        segment = self.registry.get(segment_id)
        if segment is None:
            raise UnknownSegmentError(segment_id)
        evaluated = entered = exited = 0
        after = ""
        while True:
            async with self.sessions() as session:
                page = await session.execute(
                    select(Customer.id)
                    .where(Customer.id > after)
                    .order_by(Customer.id)
                    .limit(batch_size)
                )
                customer_ids = list(page.scalars())
            if not customer_ids:
                break
            for customer_id in customer_ids:
                async with self.write() as session:
                    customer = await _lock_existing(session, customer_id)
                    if customer is None:
                        continue
                    changes = await self._reevaluate(
                        session,
                        customer,
                        [segment],
                        self.clock.now(),
                        Trigger("backfill"),
                        notify=notify,
                    )
                evaluated += 1
                entered += sum(c.change == "entered" for c in changes)
                exited += sum(c.change == "exited" for c in changes)
            after = customer_ids[-1]

        async with self.write() as session:
            await session.execute(
                update(Segment)
                .where(Segment.id == segment_id)
                .values(backfilled_at=self.clock.now())
            )
        return BackfillResult(segment_id, evaluated, entered, exited)


# -- helpers ------------------------------------------------------------------------------


def _event_time(event: EventIn) -> datetime | None:
    return to_naive_utc(event.occurred_at) if event.occurred_at is not None else None


async def _lock_existing(session: AsyncSession, customer_id: str) -> Customer | None:
    result = await session.execute(
        select(Customer).where(Customer.id == customer_id).with_for_update()
    )
    return result.scalar_one_or_none()


def _apply_traits(
    customer: Customer, traits: Mapping[str, Any], occurred: datetime, now: datetime
) -> set[str]:
    """Upsert attributes, last write wins by event time. Returns the keys that changed."""
    if not traits:
        return set()
    attributes = dict(customer.attributes)
    times = dict(customer.attribute_times)
    changed: set[str] = set()
    for key, value in traits.items():
        previous = times.get(key)
        if previous is not None and datetime.fromisoformat(previous) > occurred:
            continue  # a newer write already set this attribute
        times[key] = occurred.isoformat()
        if value is None:
            if key in attributes:
                del attributes[key]
                changed.add(key)
        elif key not in attributes or attributes[key] != value:
            attributes[key] = value
            changed.add(key)
    # Reassign: JSON columns don't track in-place mutation.
    customer.attributes = attributes
    customer.attribute_times = times
    if changed:
        customer.updated_at = now
    return changed


def _numeric_properties(properties: Mapping[str, Any]) -> dict[str, float]:
    return {
        k: float(v)
        for k, v in properties.items()
        if isinstance(v, int | float) and not isinstance(v, bool) and math.isfinite(v)
    }


async def _add_to_buckets(
    session: AsyncSession,
    customer_id: str,
    event_type: str,
    day: date,
    properties: Mapping[str, Any],
) -> None:
    # Safe without an upsert: every writer for this customer holds its row lock.
    amounts = {COUNT_FIELD: 0.0, **_numeric_properties(properties)}
    for field_name, amount in amounts.items():
        key = (customer_id, event_type, field_name, day)
        bucket = await session.get(AggregateBucket, key)
        if bucket is None:
            session.add(
                AggregateBucket(
                    customer_id=customer_id,
                    event_type=event_type,
                    field=field_name,
                    day=day,
                    count=1,
                    total=amount,
                )
            )
        else:
            bucket.count += 1
            bucket.total += amount
    await session.flush()


async def _load_aggregates(
    session: AsyncSession,
    customer_id: str,
    segments: Iterable[CompiledSegment],
    today: date,
) -> AggregateView:
    segments = list(segments)
    event_types = set().union(*(s.event_types for s in segments))
    max_days = max((s.max_window_days for s in segments), default=0)
    if not event_types:
        return AggregateView()
    rows = await session.execute(
        select(AggregateBucket).where(
            AggregateBucket.customer_id == customer_id,
            AggregateBucket.event_type.in_(sorted(event_types)),
            AggregateBucket.day >= today - timedelta(days=max_days - 1),
        )
    )
    buckets: defaultdict[tuple[str, str], dict[date, Bucket]] = defaultdict(dict)
    for b in rows.scalars():
        buckets[(b.event_type, b.field)][b.day] = Bucket(b.count, b.total)
    return AggregateView(buckets)


def _outbox_message(
    segment_id: str, customer_id: str, change: Change, now: datetime, trigger: Trigger
) -> OutboxMessage:
    message_id = str(uuid.uuid4())
    kind = f"segment.{change}"
    return OutboxMessage(
        message_id=message_id,
        kind=kind,
        segment_id=segment_id,
        customer_id=customer_id,
        payload={
            "id": message_id,
            "type": kind,
            "segment_id": segment_id,
            "customer_id": customer_id,
            "occurred_at": iso(now),
            "trigger": trigger.to_json(),
        },
        status=OutboxStatus.PENDING,
        attempts=0,
        delivered_targets=[],
        created_at=now,
        next_attempt_at=now,
    )
