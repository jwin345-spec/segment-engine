"""FastAPI application: routes, wiring and the background sweeper/dispatcher loops."""

from __future__ import annotations

import asyncio
import contextlib
import logging
from collections.abc import AsyncIterator, Awaitable, Callable
from contextlib import asynccontextmanager
from dataclasses import dataclass
from typing import Annotated, Any

import httpx
from fastapi import FastAPI, HTTPException, Query, status
from pydantic import Discriminator, Tag
from sqlalchemy import select, text
from sqlalchemy.ext.asyncio import AsyncEngine, AsyncSession, async_sessionmaker

from segment_engine.clock import Clock, SystemClock
from segment_engine.config import Settings
from segment_engine.db import Customer, Membership, Segment, create_schema, make_engine
from segment_engine.db import make_sessionmaker as make_sessions
from segment_engine.dsl import SegmentDefinition
from segment_engine.engine import IngestResult, SegmentEngine, SegmentExistsError
from segment_engine.outbox import Dispatcher
from segment_engine.registry import SegmentRegistry
from segment_engine.schemas import (
    CustomerSegmentOut,
    CustomerSegmentsOut,
    EventBatch,
    EventIn,
    IngestResponse,
    IngestResultOut,
    MemberOut,
    MembershipChangeOut,
    MembersPage,
    SegmentOut,
)

log = logging.getLogger(__name__)


def _body_kind(value: Any) -> str:
    if isinstance(value, EventBatch) or (isinstance(value, dict) and "events" in value):
        return "batch"
    return "single"


EventsBody = Annotated[
    Annotated[EventIn, Tag("single")] | Annotated[EventBatch, Tag("batch")],
    Discriminator(_body_kind),
]


@dataclass
class Services:
    settings: Settings
    db: AsyncEngine
    sessions: async_sessionmaker[AsyncSession]
    clock: Clock
    engine: SegmentEngine
    dispatcher: Dispatcher
    http: httpx.AsyncClient


def build_services(
    settings: Settings, *, clock: Clock | None = None, http: httpx.AsyncClient | None = None
) -> Services:
    db = make_engine(settings.database_url)
    sessions = make_sessions(db)
    clock = clock or SystemClock()
    http = http or httpx.AsyncClient()
    engine = SegmentEngine(sessions, SegmentRegistry(), clock, settings)
    dispatcher = Dispatcher(sessions, clock, settings, http)
    return Services(settings, db, sessions, clock, engine, dispatcher, http)


async def _run_forever(name: str, interval: float, step: Callable[[], Awaitable[bool]]) -> None:
    """Call ``step`` repeatedly; sleep ``interval`` whenever it reports no more work."""
    while True:
        try:
            more = await step()
        except Exception:
            log.exception("%s failed", name)
            more = False
        if not more:
            await asyncio.sleep(interval)


def create_app(
    settings: Settings | None = None,
    *,
    clock: Clock | None = None,
    http_client: httpx.AsyncClient | None = None,
) -> FastAPI:
    settings = settings or Settings.from_env()
    svc = build_services(settings, clock=clock, http=http_client)

    async def sweep_step() -> bool:
        return await svc.engine.sweep() >= settings.sweep_batch_size

    async def dispatch_step() -> bool:
        return await svc.dispatcher.dispatch_once() >= settings.dispatch_batch_size

    @asynccontextmanager
    async def lifespan(_: FastAPI) -> AsyncIterator[None]:
        if settings.create_schema:
            await create_schema(svc.db)
        await svc.engine.sync_registry()
        tasks: list[asyncio.Task[None]] = []
        if settings.run_background:
            tasks.append(
                asyncio.create_task(
                    _run_forever("sweeper", settings.sweep_interval_seconds, sweep_step)
                )
            )
            tasks.append(
                asyncio.create_task(
                    _run_forever("dispatcher", settings.dispatch_interval_seconds, dispatch_step)
                )
            )
        try:
            yield
        finally:
            for task in tasks:
                task.cancel()
            for task in tasks:
                with contextlib.suppress(asyncio.CancelledError):
                    await task
            if http_client is None:
                await svc.http.aclose()
            await svc.db.dispose()

    app = FastAPI(
        title="segment-engine",
        version="0.1.0",
        description="Real-time customer segments with enter/exit notifications.",
        lifespan=lifespan,
    )
    app.state.services = svc

    @app.get("/healthz")
    async def healthz() -> dict[str, str]:
        async with svc.sessions() as session:
            await session.execute(text("SELECT 1"))
        return {"status": "ok"}

    @app.post("/segments", status_code=status.HTTP_201_CREATED)
    async def create_segment(definition: SegmentDefinition) -> SegmentOut:
        try:
            row = await svc.engine.create_segment(definition)
        except SegmentExistsError as exc:
            raise HTTPException(409, f"segment {definition.id!r} already exists") from exc
        return _segment_out(row)

    @app.get("/segments")
    async def list_segments() -> list[SegmentOut]:
        async with svc.sessions() as session:
            rows = await session.execute(select(Segment).order_by(Segment.id))
            return [_segment_out(r) for r in rows.scalars()]

    @app.get("/segments/{segment_id}")
    async def get_segment(segment_id: str) -> SegmentOut:
        async with svc.sessions() as session:
            return _segment_out(await _require_segment(session, segment_id))

    @app.get("/segments/{segment_id}/members")
    async def list_members(
        segment_id: str,
        limit: Annotated[int, Query(ge=1, le=1000)] = 100,
        cursor: Annotated[str | None, Query(description="next_cursor from the last page")] = None,
    ) -> MembersPage:
        async with svc.sessions() as session:
            await _require_segment(session, segment_id)
            query = (
                select(Membership)
                .where(Membership.segment_id == segment_id, Membership.is_member.is_(True))
                .order_by(Membership.customer_id)
                .limit(limit + 1)
            )
            if cursor is not None:
                query = query.where(Membership.customer_id > cursor)
            rows = list((await session.execute(query)).scalars())
        page = rows[:limit]
        return MembersPage(
            segment_id=segment_id,
            items=[MemberOut(customer_id=m.customer_id, entered_at=m.entered_at) for m in page],
            next_cursor=page[-1].customer_id if len(rows) > limit else None,
        )

    @app.post("/events")
    async def ingest(body: EventsBody) -> IngestResponse:
        events = body.events if isinstance(body, EventBatch) else [body]
        results = await svc.engine.ingest(events)
        return IngestResponse(
            accepted=sum(r.status == "accepted" for r in results),
            duplicates=sum(r.status == "duplicate" for r in results),
            rejected=sum(r.status == "rejected" for r in results),
            results=[_result_out(r) for r in results],
        )

    @app.get("/customers/{customer_id}/segments")
    async def customer_segments(customer_id: str) -> CustomerSegmentsOut:
        async with svc.sessions() as session:
            if await session.get(Customer, customer_id) is None:
                raise HTTPException(404, f"customer {customer_id!r} not found")
            rows = await session.execute(
                select(Membership)
                .where(Membership.customer_id == customer_id, Membership.is_member.is_(True))
                .order_by(Membership.segment_id)
            )
            segments = [
                CustomerSegmentOut(segment_id=m.segment_id, entered_at=m.entered_at)
                for m in rows.scalars()
            ]
        return CustomerSegmentsOut(customer_id=customer_id, segments=segments)

    return app


async def _require_segment(session: AsyncSession, segment_id: str) -> Segment:
    row = await session.get(Segment, segment_id)
    if row is None:
        raise HTTPException(404, f"segment {segment_id!r} not found")
    return row


def _segment_out(row: Segment) -> SegmentOut:
    return SegmentOut(
        id=row.id,
        name=row.name,
        description=row.definition.get("description"),
        condition=row.definition["condition"],
        created_at=row.created_at,
        backfilled_at=row.backfilled_at,
    )


def _result_out(result: IngestResult) -> IngestResultOut:
    return IngestResultOut(
        id=result.id,
        status=result.status,
        error=result.error,
        changes=[
            MembershipChangeOut(segment_id=c.segment_id, change=c.change) for c in result.changes
        ],
    )
