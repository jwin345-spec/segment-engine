from __future__ import annotations

import calendar
import json
from dataclasses import replace
from datetime import timedelta
from typing import Any

import pytest
from sqlalchemy import func, select

from segment_engine import engine as engine_module
from segment_engine.db import Event, Membership, OutboxMessage, OutboxStatus
from segment_engine.outbox import MESSAGE_ID_HEADER, SIGNATURE_HEADER, Dispatcher, sign, verify
from tests.conftest import HOOK_A, HOOK_B, SECRET, Harness

ANY_ORDER = {"event": "placed_order", "within_days": 30}


async def rows(h: Harness, model: Any) -> int:
    async with h.services.sessions() as s:
        return (await s.execute(select(func.count()).select_from(model))).scalar_one()


async def test_membership_and_outbox_commit_together(h: Harness) -> None:
    await h.segment("buyers", ANY_ORDER)
    await h.event("o1")
    [message] = await h.outbox()
    member = await h.membership("buyers", "c1")
    assert member is not None and member.is_member
    assert message.kind == "segment.entered"
    assert message.status == OutboxStatus.PENDING
    assert message.payload["trigger"] == {"kind": "event", "event_id": "o1"}


async def test_failed_outbox_write_rolls_back_the_whole_event(
    h: Harness, monkeypatch: pytest.MonkeyPatch
) -> None:
    await h.segment("buyers", ANY_ORDER)

    def broken(*_: Any, **__: Any) -> OutboxMessage:
        raise RuntimeError("outbox unavailable")

    monkeypatch.setattr(engine_module, "_outbox_message", broken)
    with pytest.raises(RuntimeError):
        await h.event("o1")
    # Nothing half-written: no membership, no outbox row, and the event id is not burned.
    assert await rows(h, Membership) == 0
    assert await rows(h, OutboxMessage) == 0
    assert await rows(h, Event) == 0

    monkeypatch.undo()
    retry = await h.event("o1")
    assert retry.status == "accepted"
    assert await h.members("buyers") == {"c1"}
    assert await rows(h, OutboxMessage) == 1


async def test_delivery_is_signed_and_marks_the_message_delivered(h: Harness) -> None:
    await h.segment("buyers", ANY_ORDER)
    await h.event("o1")
    assert await h.services.dispatcher.dispatch_once() == 1

    [request] = h.hooks.requests
    body = request.content
    assert str(request.url) == HOOK_A
    assert verify(
        SECRET,
        body,
        request.headers[SIGNATURE_HEADER],
        now=calendar.timegm(h.clock.now().timetuple()),
    )
    payload = json.loads(body)
    assert payload["type"] == "segment.entered"
    assert payload["segment_id"] == "buyers"
    assert payload["customer_id"] == "c1"
    assert request.headers[MESSAGE_ID_HEADER] == payload["id"]

    [message] = await h.outbox()
    assert message.status == OutboxStatus.DELIVERED
    assert message.attempts == 1
    assert await h.services.dispatcher.dispatch_once() == 0  # nothing left


async def test_failed_delivery_is_retried_with_backoff(h: Harness) -> None:
    await h.segment("buyers", ANY_ORDER)
    await h.event("o1")
    h.hooks.fail(HOOK_A, 503)
    dispatcher = h.services.dispatcher

    assert await dispatcher.dispatch_once() == 1
    [message] = await h.outbox()
    assert message.status == OutboxStatus.PENDING
    assert message.attempts == 1
    assert message.last_error == f"{HOOK_A}: HTTP 503"
    assert message.next_attempt_at == h.clock.now() + timedelta(seconds=10)

    assert await dispatcher.dispatch_once() == 0  # backing off
    h.clock.advance(seconds=10)
    assert await dispatcher.dispatch_once() == 1
    [message] = await h.outbox()
    assert message.status == OutboxStatus.DELIVERED
    assert len(h.hooks.requests) == 2
    # Same message id on the retry, so receivers can deduplicate.
    ids = {r.headers[MESSAGE_ID_HEADER] for r in h.hooks.requests}
    assert ids == {message.message_id}


async def test_message_is_dead_after_max_attempts(h: Harness) -> None:
    await h.segment("buyers", ANY_ORDER)
    await h.event("o1")
    h.hooks.fail(HOOK_A, 500, 500, 500)
    for _ in range(3):
        await h.services.dispatcher.dispatch_once()
        h.clock.advance(hours=1)
    [message] = await h.outbox()
    assert message.status == OutboxStatus.DEAD
    assert message.attempts == 3


async def test_exit_waits_for_the_pending_enter_of_the_same_customer(h: Harness) -> None:
    await h.segment("vip", {"attribute": "vip", "op": "eq", "value": True})
    await h.event("t1", type="identify", traits={"vip": True})
    h.clock.advance(seconds=1)
    await h.event("t2", type="identify", traits={"vip": False})
    await h.event("other", customer_id="c2", type="identify", traits={"vip": True})
    h.hooks.fail(HOOK_A, 500)

    await h.services.dispatcher.dispatch_once()
    # c1's enter failed, so c1's exit was held back; c2 is independent.
    sent = [
        (json.loads(r.content)["customer_id"], json.loads(r.content)["type"])
        for r in h.hooks.requests
    ]
    assert sent == [("c1", "segment.entered"), ("c2", "segment.entered")]

    h.clock.advance(minutes=5)
    await h.services.dispatcher.dispatch_once()  # enter succeeds; exit is next in line
    await h.services.dispatcher.dispatch_once()
    sent = [
        (json.loads(r.content)["customer_id"], json.loads(r.content)["type"])
        for r in h.hooks.requests
    ]
    assert sent[2:] == [("c1", "segment.entered"), ("c1", "segment.exited")]
    assert {m.status for m in await h.outbox()} == {OutboxStatus.DELIVERED}


async def test_only_failed_targets_are_retried(h: Harness) -> None:
    settings = replace(h.settings, webhook_urls=(HOOK_A, HOOK_B))
    dispatcher = Dispatcher(h.services.sessions, h.clock, settings, h.services.http)
    await h.segment("buyers", ANY_ORDER)
    await h.event("o1")
    h.hooks.fail(HOOK_B, 502)

    await dispatcher.dispatch_once()
    [message] = await h.outbox()
    assert message.delivered_targets == [HOOK_A]
    assert message.status == OutboxStatus.PENDING

    h.clock.advance(minutes=1)
    await dispatcher.dispatch_once()
    assert [str(r.url) for r in h.hooks.requests] == [HOOK_A, HOOK_B, HOOK_B]
    [message] = await h.outbox()
    assert message.status == OutboxStatus.DELIVERED


async def test_no_webhooks_configured_leaves_messages_in_the_outbox(h: Harness) -> None:
    dispatcher = Dispatcher(
        h.services.sessions, h.clock, replace(h.settings, webhook_urls=()), h.services.http
    )
    await h.segment("buyers", ANY_ORDER)
    await h.event("o1")
    assert await dispatcher.dispatch_once() == 0
    [message] = await h.outbox()
    assert message.status == OutboxStatus.PENDING


def test_signature_verification() -> None:
    body = b'{"type":"segment.entered"}'
    header = sign(SECRET, body, 1_700_000_000)
    assert verify(SECRET, body, header, now=1_700_000_010)
    assert not verify(SECRET, body + b" ", header, now=1_700_000_010)
    assert not verify("other-secret", body, header, now=1_700_000_010)
    assert not verify(SECRET, body, header, now=1_700_000_000 + 301)  # replayed too late
    assert not verify(SECRET, body, "garbage", now=1_700_000_000)
