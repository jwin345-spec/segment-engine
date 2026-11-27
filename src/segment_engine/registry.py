"""In-memory index of compiled segments.

Answers the question incremental evaluation asks on every event: which segments can this
event affect? A segment is affected if it reads the event's type or any attribute the event
changed.
"""

from __future__ import annotations

from collections import defaultdict
from collections.abc import Iterable

from sqlalchemy import func, select
from sqlalchemy.ext.asyncio import AsyncSession

from segment_engine.db import Segment
from segment_engine.dsl import SegmentDefinition
from segment_engine.evaluator import CompiledSegment, compile_segment


class SegmentRegistry:
    def __init__(self) -> None:
        self._segments: dict[str, CompiledSegment] = {}
        self._by_event: defaultdict[str, set[str]] = defaultdict(set)
        self._by_attribute: defaultdict[str, set[str]] = defaultdict(set)

    def __len__(self) -> int:
        return len(self._segments)

    def add(self, segment: CompiledSegment) -> None:
        self._segments[segment.id] = segment
        for event_type in segment.event_types:
            self._by_event[event_type].add(segment.id)
        for attribute in segment.attributes:
            self._by_attribute[attribute].add(segment.id)

    def get(self, segment_id: str) -> CompiledSegment | None:
        return self._segments.get(segment_id)

    def all(self) -> list[CompiledSegment]:
        return list(self._segments.values())

    def affected_by(
        self, event_type: str, changed_attributes: Iterable[str]
    ) -> list[CompiledSegment]:
        ids = set(self._by_event.get(event_type, ()))
        for attribute in changed_attributes:
            ids |= self._by_attribute.get(attribute, set())
        return [self._segments[i] for i in sorted(ids)]

    async def sync(self, session: AsyncSession) -> None:
        """Load segments created by this or another process since the last sync.

        Definitions are immutable and never deleted, so comparing the row count is enough
        to detect new ones.
        """
        count = (await session.execute(select(func.count()).select_from(Segment))).scalar_one()
        if count == len(self._segments):
            return
        rows = await session.execute(select(Segment).where(Segment.id.not_in(list(self._segments))))
        for row in rows.scalars():
            self.add(compile_segment(SegmentDefinition.model_validate(row.definition)))
