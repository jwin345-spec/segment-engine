from __future__ import annotations

from pathlib import Path

import pytest

from segment_engine.__main__ import main
from segment_engine.engine import UnknownSegmentError
from tests.conftest import Harness


async def seed(h: Harness) -> None:
    await h.event("a1", "alice", traits={"plan": "pro"})
    await h.event("a2", "alice")
    await h.event("b1", "bob", traits={"plan": "free"})
    await h.event("c1", "carol", type="identify", traits={"plan": "pro"})


async def test_backfill_evaluates_existing_customers(h: Harness) -> None:
    await seed(h)
    await h.segment(
        "pro_buyers",
        {
            "all": [
                {"attribute": "plan", "op": "eq", "value": "pro"},
                {"event": "placed_order", "within_days": 30},
            ]
        },
    )
    assert await h.members("pro_buyers") == set()  # a new segment knows nothing yet

    result = await h.engine.backfill("pro_buyers", batch_size=2)
    assert (result.evaluated, result.entered, result.exited) == (3, 1, 0)
    assert await h.members("pro_buyers") == {"alice"}
    assert [(m.kind, m.payload["trigger"]) for m in await h.outbox()] == [
        ("segment.entered", {"kind": "backfill"})
    ]

    # Windows still expire for backfilled members.
    row = await h.membership("pro_buyers", "alice")
    assert row is not None and row.next_evaluation_at is not None

    segment = (await h.api.get("/segments/pro_buyers")).json()
    assert segment["backfilled_at"] is not None

    again = await h.engine.backfill("pro_buyers")
    assert (again.entered, again.exited) == (0, 0)


async def test_backfill_without_notifications(h: Harness) -> None:
    await seed(h)
    await h.segment("pro", {"attribute": "plan", "op": "eq", "value": "pro"})
    # seeding happened before the segment existed, so the outbox is empty so far
    result = await h.engine.backfill("pro", notify=False)
    assert result.entered == 2
    assert await h.members("pro") == {"alice", "carol"}
    assert await h.outbox() == []


async def test_backfill_unknown_segment(h: Harness) -> None:
    with pytest.raises(UnknownSegmentError):
        await h.engine.backfill("missing")


def test_cli_validate(tmp_path: Path, capsys: pytest.CaptureFixture[str]) -> None:
    good = tmp_path / "good.json"
    good.write_text(
        '{"id": "s", "name": "S", "condition": {"event": "placed_order", "within_days": 7}}'
    )
    bad = tmp_path / "bad.json"
    bad.write_text('{"id": "s", "name": "S", "condition": {"event": "placed_order"}}')

    with pytest.raises(SystemExit) as ok:
        main(["validate", str(good)])
    assert ok.value.code == 0
    assert "ok: s" in capsys.readouterr().out

    with pytest.raises(SystemExit) as failed:
        main(["validate", str(bad)])
    assert failed.value.code == 1
    assert "within_days" in capsys.readouterr().err
