"""Compile segment definitions into evaluators.

A definition is compiled once, when it is created or loaded. The result is a tree of plain
closures plus the metadata incremental evaluation needs: which event types and attributes
the segment reads (to decide whether an incoming event can affect it) and which windowed
aggregates it reads (to load them and to work out when the answer can change on its own).

Evaluation itself is pure: it reads a customer's attributes and an :class:`AggregateView`
and never touches the database.
"""

from __future__ import annotations

import operator
from collections.abc import Callable, Mapping
from dataclasses import dataclass
from datetime import date, datetime, time, timedelta
from typing import Any

from segment_engine.dsl import (
    AllOf,
    AnyOf,
    AttributeCondition,
    Condition,
    EventCondition,
    NotOf,
    SegmentDefinition,
)

#: The field name under which plain event counts are bucketed.
COUNT_FIELD = ""

_MISSING = object()

_COMPARE: dict[str, Callable[[Any, Any], bool]] = {
    "eq": operator.eq,
    "gt": operator.gt,
    "gte": operator.ge,
    "lt": operator.lt,
    "lte": operator.le,
}


@dataclass(frozen=True, slots=True)
class Bucket:
    """Events of one type (and one numeric field) on one UTC day."""

    count: int = 0
    total: float = 0.0


@dataclass(frozen=True, slots=True)
class WindowSpec:
    event_type: str
    field: str  # COUNT_FIELD for counts
    days: int

    def first_day(self, today: date) -> date:
        """Oldest day inside the window. A window of N days is today plus the N-1 before it."""
        return today - timedelta(days=self.days - 1)


class AggregateView:
    """A customer's daily buckets, keyed by (event type, field) and then by day."""

    def __init__(self, buckets: Mapping[tuple[str, str], Mapping[date, Bucket]] | None = None):
        self._buckets = buckets or {}

    def _in_window(self, spec: WindowSpec, today: date) -> list[tuple[date, Bucket]]:
        start = spec.first_day(today)
        days = self._buckets.get((spec.event_type, spec.field), {})
        return [(d, b) for d, b in days.items() if d >= start]

    def count(self, spec: WindowSpec, today: date) -> int:
        return sum(b.count for _, b in self._in_window(spec, today))

    def total(self, spec: WindowSpec, today: date) -> float:
        return sum(b.total for _, b in self._in_window(spec, today))

    def next_change(self, spec: WindowSpec, today: date) -> datetime | None:
        """When the windowed value next changes if no new events arrive.

        That is the moment the oldest bucket still inside the window falls out of it:
        midnight UTC, ``days`` days after that bucket's day.
        """
        in_window = self._in_window(spec, today)
        if not in_window:
            return None
        oldest = min(d for d, _ in in_window)
        return datetime.combine(oldest + timedelta(days=spec.days), time.min)


@dataclass(frozen=True, slots=True)
class EvalContext:
    attributes: Mapping[str, Any]
    aggregates: AggregateView
    today: date


@dataclass(frozen=True, slots=True)
class Evaluation:
    member: bool
    #: Earliest time the result could change with no new events, or None if it cannot.
    next_evaluation_at: datetime | None


Predicate = Callable[[EvalContext], bool]


@dataclass(frozen=True)
class CompiledSegment:
    definition: SegmentDefinition
    predicate: Predicate
    event_types: frozenset[str]
    attributes: frozenset[str]  # top-level attribute keys
    windows: frozenset[WindowSpec]

    @property
    def id(self) -> str:
        return self.definition.id

    @property
    def max_window_days(self) -> int:
        return max((w.days for w in self.windows), default=0)

    def evaluate(
        self, attributes: Mapping[str, Any], aggregates: AggregateView, now: datetime
    ) -> Evaluation:
        today = now.date()
        member = self.predicate(EvalContext(attributes, aggregates, today))
        # Conservative: re-check whenever any window this segment reads loses a bucket. The
        # result may not flip at that moment, but it cannot flip at any other moment.
        changes = [t for w in self.windows if (t := aggregates.next_change(w, today)) is not None]
        return Evaluation(member=member, next_evaluation_at=min(changes, default=None))


def compile_segment(definition: SegmentDefinition) -> CompiledSegment:
    event_types: set[str] = set()
    attributes: set[str] = set()
    windows: set[WindowSpec] = set()

    def build(node: Condition) -> Predicate:
        if isinstance(node, AllOf):
            parts = [build(c) for c in node.all]
            return lambda ctx: all(p(ctx) for p in parts)
        if isinstance(node, AnyOf):
            parts = [build(c) for c in node.any]
            return lambda ctx: any(p(ctx) for p in parts)
        if isinstance(node, NotOf):
            inner = build(node.not_)
            return lambda ctx: not inner(ctx)
        if isinstance(node, AttributeCondition):
            attributes.add(node.attribute.split(".", 1)[0])
            return _attribute_predicate(node)
        event_types.add(node.event)
        spec = WindowSpec(node.event, node.field or COUNT_FIELD, node.within_days)
        windows.add(spec)
        return _event_predicate(node, spec)

    predicate = build(definition.condition)
    return CompiledSegment(
        definition=definition,
        predicate=predicate,
        event_types=frozenset(event_types),
        attributes=frozenset(attributes),
        windows=frozenset(windows),
    )


def _event_predicate(node: EventCondition, spec: WindowSpec) -> Predicate:
    compare = _COMPARE[node.op]
    target = node.value
    if node.measure == "count":
        return lambda ctx: compare(ctx.aggregates.count(spec, ctx.today), target)
    return lambda ctx: compare(ctx.aggregates.total(spec, ctx.today), target)


def _attribute_predicate(node: AttributeCondition) -> Predicate:
    path = node.attribute.split(".")
    expected = node.value

    def get(ctx: EvalContext) -> Any:
        current: Any = ctx.attributes
        for key in path:
            if not isinstance(current, Mapping) or key not in current:
                return _MISSING
            current = current[key]
        return _MISSING if current is None else current

    match node.op:
        case "exists":
            return lambda ctx: get(ctx) is not _MISSING
        case "eq":
            return lambda ctx: _same(get(ctx), expected)
        case "neq":
            return lambda ctx: not _same(get(ctx), expected)
        case "in":
            options = expected if isinstance(expected, list) else [expected]
            return lambda ctx: any(_same(get(ctx), o) for o in options)
        case "contains":

            def contains(ctx: EvalContext) -> bool:
                actual = get(ctx)
                if isinstance(actual, str) and isinstance(expected, str):
                    return expected in actual
                if isinstance(actual, list):
                    return any(_same(item, expected) for item in actual)
                return False

            return contains
        case _:
            compare = _COMPARE[node.op]

            def numeric(ctx: EvalContext) -> bool:
                actual = get(ctx)
                return _is_number(actual) and compare(actual, expected)

            return numeric


def _same(actual: Any, expected: Any) -> bool:
    # Keep JSON types apart: true must not equal 1, and "1" must not equal 1.
    if isinstance(actual, bool) or isinstance(expected, bool):
        return type(actual) is type(expected) and actual == expected
    if _is_number(actual) and _is_number(expected):
        return bool(actual == expected)
    return type(actual) is type(expected) and actual == expected


def _is_number(value: object) -> bool:
    return isinstance(value, int | float) and not isinstance(value, bool)
