"""Segment definition DSL.

A segment is a JSON document with a boolean condition tree::

    {
      "id": "repeat_buyers",
      "name": "Repeat buyers",
      "condition": {
        "all": [
          {"attribute": "country", "op": "in", "value": ["US", "CA"]},
          {"event": "placed_order", "measure": "count", "op": "gte", "value": 2,
           "within_days": 30}
        ]
      }
    }

Node kinds are told apart by their key: ``all``, ``any``, ``not``, ``attribute`` or ``event``.
Every model forbids unknown keys, so a typo is an error instead of a silently ignored field.
Structural problems (wrong operator for a value, ``sum`` without a ``field``, a tree that is
too large) are rejected here, before a definition is ever compiled or stored.
"""

from __future__ import annotations

import math
from typing import Annotated, Any, Literal

from pydantic import (
    BaseModel,
    ConfigDict,
    Discriminator,
    Field,
    StringConstraints,
    Tag,
    model_validator,
)

MAX_DEPTH = 10
MAX_NODES = 100
MAX_WINDOW_DAYS = 365
#: Upper bound for relative-date attribute operators (about 100 years).
MAX_DATE_OFFSET_DAYS = 36_500

Scalar = str | int | float | bool

AttributePath = Annotated[
    str,
    StringConstraints(
        pattern=r"^[A-Za-z_][A-Za-z0-9_]*(\.[A-Za-z_][A-Za-z0-9_]*)*$", max_length=200
    ),
]
EventType = Annotated[
    str, StringConstraints(pattern=r"^[A-Za-z0-9_.:-]+$", min_length=1, max_length=100)
]
FieldName = Annotated[str, StringConstraints(pattern=r"^[A-Za-z_][A-Za-z0-9_]*$", max_length=100)]
SegmentId = Annotated[
    str, StringConstraints(pattern=r"^[a-z0-9][a-z0-9_-]*$", min_length=1, max_length=64)
]

AttributeOp = Literal[
    "eq",
    "neq",
    "in",
    "gt",
    "gte",
    "lt",
    "lte",
    "exists",
    "contains",
    "in_last_days",
    "at_least_days_ago",
]
CompareOp = Literal["eq", "gt", "gte", "lt", "lte"]


class _Node(BaseModel):
    model_config = ConfigDict(extra="forbid", frozen=True, populate_by_name=True)


class AttributeCondition(_Node):
    """Compare a profile attribute. ``attribute`` may be a dotted path into nested objects.

    ``in_last_days`` and ``at_least_days_ago`` read the attribute as an ISO 8601 date and
    compare its age in whole UTC days with ``value``.
    """

    attribute: AttributePath
    op: AttributeOp
    value: Scalar | list[Scalar] | None = None

    @model_validator(mode="after")
    def _check_value(self) -> AttributeCondition:
        v = self.value
        if self.op == "exists":
            if v is not None:
                raise ValueError("'exists' takes no value")
        elif self.op == "in":
            if not isinstance(v, list) or not v:
                raise ValueError("'in' needs a non-empty list value")
        elif self.op in ("gt", "gte", "lt", "lte"):
            if not _is_number(v):
                raise ValueError(f"'{self.op}' needs a numeric value")
        elif self.op in ("in_last_days", "at_least_days_ago"):
            if type(v) is not int or not 1 <= v <= MAX_DATE_OFFSET_DAYS:
                raise ValueError(
                    f"'{self.op}' needs a whole number of days from 1 to {MAX_DATE_OFFSET_DAYS}"
                )
        elif v is None or isinstance(v, list):
            raise ValueError(f"'{self.op}' needs a single (non-list) value")
        return self


class EventCondition(_Node):
    """Aggregate a customer's events of one type over a trailing window of days.

    ``{"event": "viewed_product", "within_days": 7}`` means "at least one in the last 7 days"
    (``measure`` defaults to ``count``, ``op`` to ``gte`` and ``value`` to 1).
    """

    event: EventType
    measure: Literal["count", "sum"] = "count"
    field: FieldName | None = None
    op: CompareOp = "gte"
    value: int | float = 1
    within_days: int = Field(ge=1, le=MAX_WINDOW_DAYS)

    @model_validator(mode="after")
    def _check_measure(self) -> EventCondition:
        if not math.isfinite(self.value):
            raise ValueError("value must be a finite number")
        if self.measure == "sum" and self.field is None:
            raise ValueError("'sum' needs a 'field' (a numeric event property)")
        if self.measure == "count":
            if self.field is not None:
                raise ValueError("'count' does not take a 'field'")
            if self.value < 0 or self.value != int(self.value):
                raise ValueError("'count' compares against a non-negative whole number")
        return self


class AllOf(_Node):
    all: list[Condition] = Field(min_length=1, max_length=MAX_NODES)


class AnyOf(_Node):
    any: list[Condition] = Field(min_length=1, max_length=MAX_NODES)


class NotOf(_Node):
    not_: Condition = Field(alias="not")


_KINDS = ("all", "any", "not", "attribute", "event")
_MODEL_KINDS: dict[type[BaseModel], str] = {
    AllOf: "all",
    AnyOf: "any",
    NotOf: "not",
    AttributeCondition: "attribute",
    EventCondition: "event",
}


def _condition_kind(value: Any) -> str | None:
    if isinstance(value, dict):
        return next((k for k in _KINDS if k in value), None)
    return _MODEL_KINDS.get(type(value))


Condition = Annotated[
    Annotated[AllOf, Tag("all")]
    | Annotated[AnyOf, Tag("any")]
    | Annotated[NotOf, Tag("not")]
    | Annotated[AttributeCondition, Tag("attribute")]
    | Annotated[EventCondition, Tag("event")],
    Discriminator(
        _condition_kind,
        custom_error_type="invalid_condition",
        custom_error_message="a condition needs one of the keys: all, any, not, attribute, event",
    ),
]

AllOf.model_rebuild()
AnyOf.model_rebuild()
NotOf.model_rebuild()


class SegmentDefinition(_Node):
    id: SegmentId
    name: Annotated[str, StringConstraints(min_length=1, max_length=200)]
    description: Annotated[str, StringConstraints(max_length=2000)] | None = None
    condition: Condition

    @model_validator(mode="after")
    def _check_size(self) -> SegmentDefinition:
        nodes, depth = _measure(self.condition)
        if depth > MAX_DEPTH:
            raise ValueError(f"condition is nested {depth} levels deep (max {MAX_DEPTH})")
        if nodes > MAX_NODES:
            raise ValueError(f"condition has {nodes} nodes (max {MAX_NODES})")
        return self

    def to_json(self) -> dict[str, Any]:
        return self.model_dump(mode="json", by_alias=True, exclude_none=True)


def children(node: Condition) -> list[Condition]:
    if isinstance(node, AllOf):
        return node.all
    if isinstance(node, AnyOf):
        return node.any
    if isinstance(node, NotOf):
        return [node.not_]
    return []


def _measure(node: Condition) -> tuple[int, int]:
    """Return (node count, depth) of a condition tree."""
    total, deepest = 1, 0
    for child in children(node):
        n, d = _measure(child)
        total += n
        deepest = max(deepest, d)
    return total, deepest + 1


def _is_number(value: object) -> bool:
    return isinstance(value, int | float) and not isinstance(value, bool)
