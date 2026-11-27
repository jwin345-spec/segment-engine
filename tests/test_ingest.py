from __future__ import annotations

import asyncio
from datetime import timedelta
from typing import Any

import pytest
from sqlalchemy import func, select

from segment_engine.db import AggregateBucket, Customer, Event
from segment_engine.engine import IngestResult, MembershipChange
from segment_engine.evaluator import CompiledSegment
from segment_engine.schemas import EventIn
from tests.conftest import START, Harness

REPEAT_BUYER = {"event": "placed_order", "op": "gte", "value": 2, "within_days": 30}


async def count(h: Harness, model: Any) -> int:
    async with h.services.sessions() as s:
        return (await s.execute(select(func.count()).select_from(model))).scalar_one()


async def test_duplicate_event_ids_are_no_ops(h: Harness) -> None:
    await h.segment(
        "exactly_one_order", {"event": "placed_order", "op": "eq", "value": 1, "within_days": 30}
    )
    first = await h.event("e1", properties={"total": 50})
    again = await h.event("e1", properties={"total": 50})

    assert first.status == "accepted"
    assert first.changes == [MembershipChange("exactly_one_order", "c1", "entered")]
    assert again.status == "duplicate"
    assert again.changes == []
    # Counted once, so still "exactly one order", and only one notification.
    assert await h.members("exactly_one_order") == {"c1"}
    assert await count(h, Event) == 1
    assert await h.outbox_kinds() == [("segment.entered", "exactly_one_order", "c1")]


async def test_duplicates_inside_one_batch(h: Harness) -> None:
    await h.segment("repeat", REPEAT_BUYER)
    events = [EventIn(id="same", customer_id="c1", type="placed_order") for _ in range(3)]
    results = await h.engine.ingest(events)
    assert sorted(r.status for r in results) == ["accepted", "duplicate", "duplicate"]
    assert await h.members("repeat") == set()


async def test_order_of_arrival_does_not_change_the_outcome(h: Harness) -> None:
    await h.segment("repeat", REPEAT_BUYER)
    await h.segment(
        "big",
        {
            "event": "placed_order",
            "measure": "sum",
            "field": "total",
            "op": "gt",
            "value": 100,
            "within_days": 30,
        },
    )
    for customer, order in (("forward", [1, 2, 3]), ("reverse", [3, 2, 1])):
        for i in order:
            await h.event(
                f"{customer}-{i}",
                customer,
                occurred_at=START - timedelta(days=i),
                properties={"total": 40},
            )
    assert await h.members("repeat") == {"forward", "reverse"}
    assert await h.members("big") == {"forward", "reverse"}
    forward = await h.membership("repeat", "forward")
    reverse = await h.membership("repeat", "reverse")
    assert forward is not None and reverse is not None
    assert forward.next_evaluation_at == reverse.next_evaluation_at


async def test_late_event_lands_in_its_own_day(h: Harness) -> None:
    await h.segment("recent", {"event": "placed_order", "within_days": 7})
    late = await h.event("old", occurred_at=START - timedelta(days=10))
    assert late.status == "accepted"
    assert late.changes == []
    assert await h.members("recent") == set()
    async with h.services.sessions() as s:
        [bucket] = (await s.execute(select(AggregateBucket))).scalars()
    assert bucket.day == (START - timedelta(days=10)).date()


async def test_older_traits_do_not_overwrite_newer_ones(h: Harness) -> None:
    await h.segment("us", {"attribute": "country", "op": "eq", "value": "US"})
    await h.event("new", type="identify", occurred_at=START, traits={"country": "US"})
    stale = await h.event(
        "old",
        type="identify",
        occurred_at=START - timedelta(hours=1),
        traits={"country": "CA", "plan": "pro"},
    )
    assert stale.changes == []
    async with h.services.sessions() as s:
        customer = await s.get(Customer, "c1")
    assert customer is not None
    # country keeps the newer value; plan had no newer write, so the older event sets it.
    assert customer.attributes == {"country": "US", "plan": "pro"}
    assert await h.members("us") == {"c1"}


async def test_null_trait_removes_the_attribute(h: Harness) -> None:
    await h.segment("has_email", {"attribute": "email", "op": "exists"})
    await h.event("e1", type="identify", traits={"email": "a@b.c"})
    h.clock.advance(minutes=1)
    result = await h.event("e2", type="identify", traits={"email": None})
    assert result.changes == [MembershipChange("has_email", "c1", "exited")]
    assert await h.outbox_kinds() == [
        ("segment.entered", "has_email", "c1"),
        ("segment.exited", "has_email", "c1"),
    ]


async def test_events_too_far_in_the_future_are_rejected(h: Harness) -> None:
    result = await h.event("future", occurred_at=START + timedelta(hours=1))
    assert result.status == "rejected"
    assert result.error is not None
    assert await count(h, Event) == 0
    # Small skew is tolerated and counted as "now".
    ok = await h.event("skewed", occurred_at=START + timedelta(seconds=30))
    assert ok.status == "accepted"


async def test_only_segments_that_read_the_event_or_changed_attributes_are_evaluated(
    h: Harness, monkeypatch: pytest.MonkeyPatch
) -> None:
    await h.segment("orders", {"event": "placed_order", "within_days": 30})
    await h.segment("views", {"event": "viewed_product", "within_days": 30})
    await h.segment("vip", {"attribute": "vip", "op": "eq", "value": True})
    await h.event("first", type="signup")  # new customer: everything is evaluated once

    evaluated: list[str] = []
    original = CompiledSegment.evaluate

    def spy(self: CompiledSegment, *args: Any) -> Any:
        evaluated.append(self.id)
        return original(self, *args)

    monkeypatch.setattr(CompiledSegment, "evaluate", spy)

    await h.event("o1", type="placed_order")
    assert evaluated == ["orders"]
    evaluated.clear()
    await h.event("p1", type="page_view")
    assert evaluated == []
    await h.event("t1", type="identify", traits={"vip": True})
    assert evaluated == ["vip"]
    evaluated.clear()
    await h.event("t2", type="identify", traits={"vip": True})  # unchanged value
    assert evaluated == []


async def test_first_event_of_a_new_customer_evaluates_every_segment(h: Harness) -> None:
    await h.segment("no_email", {"not": {"attribute": "email", "op": "exists"}})
    result = await h.event("e1", type="page_view")
    assert result.changes == [MembershipChange("no_email", "c1", "entered")]


async def test_segments_created_elsewhere_are_picked_up(h: Harness) -> None:
    # Simulate another process: write the segment row directly, bypassing this registry.
    from segment_engine.db import Segment

    async with h.engine.write() as s:
        s.add(
            Segment(
                id="external",
                name="external",
                definition={
                    "id": "external",
                    "name": "external",
                    "condition": {"event": "placed_order", "within_days": 3},
                },
                created_at=START,
            )
        )
    result = await h.event("e1")
    assert result.changes == [MembershipChange("external", "c1", "entered")]


async def test_concurrent_ingestion_and_dispatch(h: Harness) -> None:
    await h.segment("buyers", {"event": "placed_order", "within_days": 30})
    results = await asyncio.gather(
        *(h.event(f"o{i}", f"c{i % 5}") for i in range(30)),
        *(h.event("same-id", "c9") for _ in range(5)),
        *(h.services.dispatcher.dispatch_once() for _ in range(5)),
    )
    statuses = [r.status for r in results if isinstance(r, IngestResult)]
    assert statuses.count("duplicate") == 4
    await h.services.dispatcher.dispatch_once()

    assert await h.members("buyers") == {"c0", "c1", "c2", "c3", "c4", "c9"}
    messages = await h.outbox()
    assert len(messages) == 6
    assert {m.status for m in messages} == {"delivered"}
