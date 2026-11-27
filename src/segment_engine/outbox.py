"""Outbox dispatcher: deliver enter/exit notifications to webhooks.

Delivery is at-least-once. Each message carries a stable ``id`` (also sent as the
``X-Segment-Engine-Message-Id`` header) for receivers to deduplicate on, and an
HMAC-SHA256 signature over the timestamp and the exact body bytes.

Messages for the same (segment, customer) are delivered in the order they were written: a
message waits while an older one for the same pair is still pending, so a receiver never
sees "exited" before the "entered" it follows.
"""

from __future__ import annotations

import hashlib
import hmac
import json
import logging
import time
from datetime import datetime, timedelta

import httpx
from sqlalchemy import exists, or_, select, update
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker
from sqlalchemy.orm import aliased

from segment_engine.clock import Clock
from segment_engine.config import Settings
from segment_engine.db import OutboxMessage, OutboxStatus

log = logging.getLogger(__name__)

SIGNATURE_HEADER = "X-Segment-Engine-Signature"
MESSAGE_ID_HEADER = "X-Segment-Engine-Message-Id"


def sign(secret: str, body: bytes, timestamp: int) -> str:
    """Signature header value: ``t=<unix seconds>,v1=<hex hmac of "t.body">``."""
    mac = hmac.new(secret.encode(), f"{timestamp}.".encode() + body, hashlib.sha256)
    return f"t={timestamp},v1={mac.hexdigest()}"


def verify(
    secret: str,
    body: bytes,
    header: str,
    *,
    tolerance_seconds: int = 300,
    now: float | None = None,
) -> bool:
    """Receiver-side check: valid signature and a timestamp within ``tolerance_seconds``."""
    try:
        parts = dict(item.split("=", 1) for item in header.split(","))
        timestamp = int(parts["t"])
        received = parts["v1"]
    except (KeyError, ValueError):
        return False
    current = time.time() if now is None else now
    if abs(current - timestamp) > tolerance_seconds:
        return False
    expected = sign(secret, body, timestamp).split("v1=", 1)[1]
    return hmac.compare_digest(expected, received)


class Dispatcher:
    def __init__(
        self,
        sessions: async_sessionmaker[AsyncSession],
        clock: Clock,
        settings: Settings,
        client: httpx.AsyncClient,
    ) -> None:
        self.sessions = sessions
        self.clock = clock
        self.settings = settings
        self.client = client

    async def dispatch_once(self) -> int:
        """Attempt delivery of every ready message. Returns how many were attempted."""
        if not self.settings.webhook_urls:
            return 0
        attempted = 0
        for message_id in await self._ready_ids():
            message = await self._claim(message_id)
            if message is None:
                continue  # another dispatcher took it
            attempted += 1
            await self._deliver(message)
        return attempted

    async def _ready_ids(self) -> list[int]:
        now = self.clock.now()
        older = aliased(OutboxMessage)
        blocked = exists().where(
            older.segment_id == OutboxMessage.segment_id,
            older.customer_id == OutboxMessage.customer_id,
            older.status == OutboxStatus.PENDING,
            older.id < OutboxMessage.id,
        )
        async with self.sessions() as session:
            rows = await session.execute(
                select(OutboxMessage.id)
                .where(
                    OutboxMessage.status == OutboxStatus.PENDING,
                    OutboxMessage.next_attempt_at <= now,
                    or_(OutboxMessage.locked_until.is_(None), OutboxMessage.locked_until < now),
                    ~blocked,
                )
                .order_by(OutboxMessage.id)
                .limit(self.settings.dispatch_batch_size)
            )
            return list(rows.scalars())

    async def _claim(self, message_id: int) -> OutboxMessage | None:
        """Take a short lease on a message so concurrent dispatchers don't both send it."""
        now = self.clock.now()
        lease = now + timedelta(seconds=self.settings.dispatch_lease_seconds)
        async with self.sessions.begin() as session:
            claimed = await session.execute(
                update(OutboxMessage)
                .where(
                    OutboxMessage.id == message_id,
                    OutboxMessage.status == OutboxStatus.PENDING,
                    or_(OutboxMessage.locked_until.is_(None), OutboxMessage.locked_until < now),
                )
                .values(locked_until=lease)
            )
            if claimed.rowcount != 1:  # type: ignore[attr-defined]
                return None
            return await session.get(OutboxMessage, message_id)

    async def _deliver(self, message: OutboxMessage) -> None:
        body = json.dumps(message.payload, separators=(",", ":"), sort_keys=True).encode()
        delivered = list(message.delivered_targets)
        errors: list[str] = []
        for url in self.settings.webhook_urls:
            if url in delivered:
                continue  # succeeded on an earlier attempt; only retry the failures
            error = await self._post(url, body, message.message_id)
            if error is None:
                delivered.append(url)
            else:
                errors.append(f"{url}: {error}")

        now = self.clock.now()
        attempts = message.attempts + 1
        values: dict[str, object] = {
            "attempts": attempts,
            "delivered_targets": delivered,
            "locked_until": None,
        }
        if not errors:
            values |= {"status": OutboxStatus.DELIVERED, "delivered_at": now, "last_error": None}
        else:
            values["last_error"] = "; ".join(errors)[:2000]
            if attempts >= self.settings.max_delivery_attempts:
                values["status"] = OutboxStatus.DEAD
                log.warning("outbox message %s is dead after %d attempts", message.id, attempts)
            else:
                values["next_attempt_at"] = now + self._backoff(attempts)
        async with self.sessions.begin() as session:
            await session.execute(
                update(OutboxMessage).where(OutboxMessage.id == message.id).values(**values)
            )

    async def _post(self, url: str, body: bytes, message_id: str) -> str | None:
        headers = {
            "Content-Type": "application/json",
            SIGNATURE_HEADER: sign(self.settings.webhook_secret, body, _unix(self.clock.now())),
            MESSAGE_ID_HEADER: message_id,
        }
        try:
            response = await self.client.post(
                url, content=body, headers=headers, timeout=self.settings.webhook_timeout_seconds
            )
        except httpx.HTTPError as exc:
            return f"{type(exc).__name__}: {exc}"
        if response.is_success:
            return None
        return f"HTTP {response.status_code}"

    def _backoff(self, attempts: int) -> timedelta:
        seconds = self.settings.retry_backoff_seconds * 2 ** (attempts - 1)
        return timedelta(seconds=min(seconds, self.settings.retry_backoff_max_seconds))


def _unix(value: datetime) -> int:
    return int((value - datetime(1970, 1, 1)).total_seconds())
