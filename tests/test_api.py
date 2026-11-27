from __future__ import annotations

from typing import Any

from tests.conftest import Harness

REPEAT_BUYERS = {
    "id": "repeat_buyers",
    "name": "Repeat buyers",
    "description": "Two or more orders in the last 30 days",
    "condition": {"event": "placed_order", "op": "gte", "value": 2, "within_days": 30},
}


def order(event_id: str, customer: str = "c1", **kw: Any) -> dict[str, Any]:
    return {"id": event_id, "customer_id": customer, "type": "placed_order", **kw}


async def test_healthz(h: Harness) -> None:
    response = await h.api.get("/healthz")
    assert response.status_code == 200
    assert response.json() == {"status": "ok"}


async def test_create_list_and_get_segments(h: Harness) -> None:
    created = await h.api.post("/segments", json=REPEAT_BUYERS)
    assert created.status_code == 201
    body = created.json()
    assert body["id"] == "repeat_buyers"
    assert body["condition"] == {
        "event": "placed_order",
        "measure": "count",
        "op": "gte",
        "value": 2,
        "within_days": 30,
    }
    assert body["created_at"].endswith("Z")
    assert body["backfilled_at"] is None

    assert (await h.api.post("/segments", json=REPEAT_BUYERS)).status_code == 409
    listed = await h.api.get("/segments")
    assert [s["id"] for s in listed.json()] == ["repeat_buyers"]
    fetched = await h.api.get("/segments/repeat_buyers")
    assert fetched.json()["description"] == REPEAT_BUYERS["description"]
    assert (await h.api.get("/segments/nope")).status_code == 404


async def test_invalid_definition_is_a_422_with_a_precise_location(h: Harness) -> None:
    bad = {
        **REPEAT_BUYERS,
        "condition": {"event": "placed_order", "measure": "sum", "within_days": 30},
    }
    response = await h.api.post("/segments", json=bad)
    assert response.status_code == 422
    [error] = response.json()["detail"]
    assert error["loc"][:2] == ["body", "condition"]
    assert "'sum' needs a 'field'" in error["msg"]


async def test_single_and_batch_ingestion(h: Harness) -> None:
    await h.api.post("/segments", json=REPEAT_BUYERS)

    single = await h.api.post("/events", json=order("o1", properties={"total": 20}))
    assert single.status_code == 200
    assert single.json()["accepted"] == 1

    batch = await h.api.post(
        "/events",
        json={
            "events": [
                order("o2", occurred_at="2026-03-09T08:00:00Z"),
                order("o1"),  # duplicate
                order("o3", occurred_at="2026-03-10T11:00:00+02:00", customer="c2"),
            ]
        },
    )
    body = batch.json()
    assert (body["accepted"], body["duplicates"], body["rejected"]) == (2, 1, 0)
    statuses = [(r["id"], r["status"]) for r in body["results"]]
    assert statuses == [("o2", "accepted"), ("o1", "duplicate"), ("o3", "accepted")]
    assert body["results"][0]["changes"] == [{"segment_id": "repeat_buyers", "change": "entered"}]

    customer = await h.api.get("/customers/c1/segments")
    assert customer.status_code == 200
    assert [s["segment_id"] for s in customer.json()["segments"]] == ["repeat_buyers"]
    assert (await h.api.get("/customers/c2/segments")).json()["segments"] == []
    assert (await h.api.get("/customers/ghost/segments")).status_code == 404


async def test_event_validation_errors(h: Harness) -> None:
    missing_type = await h.api.post("/events", json={"id": "x", "customer_id": "c1"})
    assert missing_type.status_code == 422
    unknown_key = await h.api.post("/events", json={**order("x"), "payload": {}})
    assert unknown_key.status_code == 422
    empty_batch = await h.api.post("/events", json={"events": []})
    assert empty_batch.status_code == 422


async def test_members_are_paginated(h: Harness) -> None:
    await h.api.post(
        "/segments",
        json={
            "id": "buyers",
            "name": "Buyers",
            "condition": {"event": "placed_order", "within_days": 30},
        },
    )
    await h.api.post("/events", json={"events": [order(f"o{i}", f"c{i}") for i in range(5)]})

    seen: list[str] = []
    cursor: str | None = None
    pages = 0
    while True:
        params: dict[str, Any] = {"limit": 2}
        if cursor:
            params["cursor"] = cursor
        page = (await h.api.get("/segments/buyers/members", params=params)).json()
        seen += [m["customer_id"] for m in page["items"]]
        pages += 1
        cursor = page["next_cursor"]
        if cursor is None:
            break
    assert seen == ["c0", "c1", "c2", "c3", "c4"]
    assert pages == 3
    assert (await h.api.get("/segments/nope/members")).status_code == 404
