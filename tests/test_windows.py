"""Time-based exits and entries, driven by the sweeper and a manual clock."""

from __future__ import annotations

from datetime import datetime, time, timedelta

from sqlalchemy import select

from segment_engine.db import AggregateBucket
from tests.conftest import START, Harness

REPEAT_BUYER = {"event": "placed_order", "op": "gte", "value": 2, "within_days": 30}


def midnight(days_after_start: int) -> datetime:
    return datetime.combine(START.date() + timedelta(days=days_after_start), time.min)


async def test_member_exits_when_qualifying_events_age_out(h: Harness) -> None:
    await h.segment("repeat", REPEAT_BUYER)
    await h.event("o1", occurred_at=START - timedelta(days=5))
    await h.event("o2", occurred_at=START)
    assert await h.members("repeat") == {"c1"}

    row = await h.membership("repeat", "c1")
    assert row is not None
    # The order from 5 days ago is the first to leave the 30-day window.
    assert row.next_evaluation_at == midnight(25)

    h.clock.set(midnight(25) - timedelta(seconds=1))
    assert await h.engine.sweep() == 0
    assert await h.members("repeat") == {"c1"}

    h.clock.set(midnight(25) + timedelta(minutes=3))
    assert await h.engine.sweep() == 1
    assert await h.members("repeat") == set()

    exited = (await h.outbox())[-1]
    assert exited.kind == "segment.exited"
    assert exited.payload["trigger"] == {"kind": "schedule"}

    # Still one order in the window, so a re-check stays scheduled for when it expires...
    row = await h.membership("repeat", "c1")
    assert row is not None and not row.is_member
    assert row.next_evaluation_at == midnight(30)

    # ...after which nothing can change without new events, and the row goes away.
    h.clock.set(midnight(30))
    assert await h.engine.sweep() == 1
    assert await h.membership("repeat", "c1") is None
    assert [m.kind for m in await h.outbox()] == ["segment.entered", "segment.exited"]


async def test_new_event_reschedules_the_exit(h: Harness) -> None:
    await h.segment("recent_buyer", {"event": "placed_order", "within_days": 7})
    await h.event("o1")
    h.clock.set(midnight(5))
    await h.event("o2")

    # The re-check is still due at day 7 (o1 expires), but o2 keeps the customer in.
    h.clock.set(midnight(7))
    assert await h.engine.sweep() == 1
    assert await h.members("recent_buyer") == {"c1"}
    row = await h.membership("recent_buyer", "c1")
    assert row is not None
    assert row.next_evaluation_at == midnight(12)

    h.clock.set(midnight(12))
    await h.engine.sweep()
    assert await h.members("recent_buyer") == set()
    assert [m.kind for m in await h.outbox()] == ["segment.entered", "segment.exited"]


async def test_customer_can_enter_when_an_excluding_event_expires(h: Harness) -> None:
    await h.segment(
        "browsed_not_bought",
        {
            "all": [
                {"event": "viewed_product", "within_days": 30},
                {"not": {"event": "placed_order", "within_days": 7}},
            ]
        },
    )
    # Bought, then kept browsing: excluded while the order is within the last 7 days.
    await h.event("o1", type="placed_order")
    await h.event("v1", type="viewed_product")
    assert await h.members("browsed_not_bought") == set()

    h.clock.set(midnight(7))
    await h.engine.sweep()
    assert await h.members("browsed_not_bought") == {"c1"}
    assert [(m.kind, m.payload["trigger"]["kind"]) for m in await h.outbox()] == [
        ("segment.entered", "schedule")
    ]


async def test_sweep_skips_memberships_an_event_already_reevaluated(h: Harness) -> None:
    await h.segment("recent_buyer", {"event": "placed_order", "within_days": 7})
    await h.event("o1")
    h.clock.set(midnight(7))
    await h.event("o2")  # re-evaluated by the event, rescheduled to day 14
    assert await h.engine.sweep() == 0
    assert [m.kind for m in await h.outbox()] == ["segment.entered"]


async def test_sweep_prunes_buckets_older_than_any_window(h: Harness) -> None:
    await h.event("ancient", occurred_at=START - timedelta(days=400))
    await h.event("recent", occurred_at=START - timedelta(days=10))
    await h.engine.sweep()
    async with h.services.sessions() as s:
        days = list((await s.execute(select(AggregateBucket.day))).scalars())
    assert days == [(START - timedelta(days=10)).date()]


async def test_sweeper_moves_customers_on_relative_date_boundaries(h: Harness) -> None:
    await h.segment("new", {"attribute": "signed_up_at", "op": "in_last_days", "value": 7})
    await h.segment("settled", {"attribute": "signed_up_at", "op": "at_least_days_ago", "value": 7})
    await h.event("e1", type="identify", traits={"signed_up_at": START.date().isoformat()})
    assert await h.members("new") == {"c1"}
    assert await h.members("settled") == set()

    h.clock.set(midnight(7) - timedelta(seconds=1))
    assert await h.engine.sweep() == 0

    h.clock.set(midnight(7))
    assert await h.engine.sweep() == 1
    assert await h.members("new") == set()
    assert await h.members("settled") == {"c1"}
    # Neither answer can change again without an event.
    assert await h.membership("new", "c1") is None
    row = await h.membership("settled", "c1")
    assert row is not None and row.next_evaluation_at is None
    assert sorted((m.kind, m.segment_id) for m in await h.outbox()) == [
        ("segment.entered", "new"),
        ("segment.entered", "settled"),
        ("segment.exited", "new"),
    ]


async def test_changing_a_date_attribute_reschedules(h: Harness) -> None:
    await h.segment("settled", {"attribute": "d", "op": "at_least_days_ago", "value": 7})
    await h.event("e1", type="identify", traits={"d": START.date().isoformat()})
    h.clock.advance(days=1)
    await h.event("e2", type="identify", traits={"d": h.clock.now().date().isoformat()})
    row = await h.membership("settled", "c1")
    assert row is not None and row.next_evaluation_at == midnight(8)

    await h.event("e3", type="identify", traits={"d": None})
    assert await h.membership("settled", "c1") is None
