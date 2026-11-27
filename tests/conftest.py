from __future__ import annotations

from collections.abc import AsyncIterator
from dataclasses import dataclass, field
from datetime import datetime
from pathlib import Path
from typing import Any

import httpx
import pytest
from sqlalchemy import select

from segment_engine.app import Services, create_app
from segment_engine.clock import ManualClock
from segment_engine.config import Settings
from segment_engine.db import Membership, OutboxMessage
from segment_engine.dsl import SegmentDefinition
from segment_engine.engine import IngestResult, SegmentEngine
from segment_engine.schemas import EventIn

START = datetime(2026, 3, 10, 12, 0)
HOOK_A = "https://hooks.test/a"
HOOK_B = "https://hooks.test/b"
SECRET = "test-secret"


@dataclass
class FakeWebhooks:
    """Stands in for the receiving endpoints. Queue status codes per URL to simulate failures."""

    requests: list[httpx.Request] = field(default_factory=list)
    planned: dict[str, list[int]] = field(default_factory=dict)

    def fail(self, url: str, *codes: int) -> None:
        self.planned.setdefault(url, []).extend(codes)

    def handler(self, request: httpx.Request) -> httpx.Response:
        self.requests.append(request)
        queue = self.planned.get(str(request.url), [])
        return httpx.Response(queue.pop(0) if queue else 200)


@dataclass
class Harness:
    clock: ManualClock
    settings: Settings
    services: Services
    api: httpx.AsyncClient
    hooks: FakeWebhooks

    @property
    def engine(self) -> SegmentEngine:
        return self.services.engine

    async def segment(self, segment_id: str, condition: dict[str, Any]) -> None:
        definition = SegmentDefinition.model_validate(
            {"id": segment_id, "name": segment_id, "condition": condition}
        )
        await self.engine.create_segment(definition)

    async def event(
        self,
        event_id: str,
        customer_id: str = "c1",
        type: str = "placed_order",
        **kw: Any,
    ) -> IngestResult:
        [result] = await self.engine.ingest(
            [EventIn(id=event_id, customer_id=customer_id, type=type, **kw)]
        )
        return result

    async def members(self, segment_id: str) -> set[str]:
        async with self.services.sessions() as s:
            rows = await s.execute(
                select(Membership.customer_id).where(
                    Membership.segment_id == segment_id, Membership.is_member.is_(True)
                )
            )
            return set(rows.scalars())

    async def membership(self, segment_id: str, customer_id: str) -> Membership | None:
        async with self.services.sessions() as s:
            return await s.get(Membership, (segment_id, customer_id))

    async def outbox(self) -> list[OutboxMessage]:
        async with self.services.sessions() as s:
            rows = await s.execute(select(OutboxMessage).order_by(OutboxMessage.id))
            return list(rows.scalars())

    async def outbox_kinds(self) -> list[tuple[str, str, str]]:
        return [(m.kind, m.segment_id, m.customer_id) for m in await self.outbox()]


@pytest.fixture
def settings(tmp_path: Path) -> Settings:
    return Settings(
        database_url=f"sqlite+aiosqlite:///{tmp_path / 'test.db'}",
        webhook_urls=(HOOK_A,),
        webhook_secret=SECRET,
        max_delivery_attempts=3,
        retry_backoff_seconds=10.0,
        run_background=False,
    )


@pytest.fixture
async def h(settings: Settings) -> AsyncIterator[Harness]:
    clock = ManualClock(START)
    hooks = FakeWebhooks()
    http = httpx.AsyncClient(transport=httpx.MockTransport(hooks.handler))
    app = create_app(settings, clock=clock, http_client=http)
    async with (
        app.router.lifespan_context(app),
        httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url="http://test") as api,
    ):
        yield Harness(clock, settings, app.state.services, api, hooks)
    await http.aclose()
