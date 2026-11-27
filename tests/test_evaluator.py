from __future__ import annotations

from datetime import date, datetime, timedelta
from typing import Any

import pytest

from segment_engine.dsl import SegmentDefinition
from segment_engine.evaluator import (
    COUNT_FIELD,
    AggregateView,
    Bucket,
    CompiledSegment,
    WindowSpec,
    compile_segment,
)

NOW = datetime(2026, 3, 10, 15, 30)
TODAY = NOW.date()


def compiled(condition: dict[str, Any]) -> CompiledSegment:
    return compile_segment(
        SegmentDefinition.model_validate({"id": "s", "name": "s", "condition": condition})
    )


def view(**series: dict[int, tuple[int, float]]) -> AggregateView:
    """``view(placed_order={0: (1, 0.0), 3: (2, 0.0)})``: keys are days ago.

    A ``__`` in the keyword separates event type and field: ``placed_order__total``.
    """
    buckets: dict[tuple[str, str], dict[date, Bucket]] = {}
    for key, days in series.items():
        event_type, _, field = key.partition("__")
        buckets[(event_type, field or COUNT_FIELD)] = {
            TODAY - timedelta(days=ago): Bucket(c, t) for ago, (c, t) in days.items()
        }
    return AggregateView(buckets)


def matches(
    condition: dict[str, Any],
    attributes: dict[str, Any] | None = None,
    aggregates: AggregateView | None = None,
) -> bool:
    result = compiled(condition).evaluate(attributes or {}, aggregates or AggregateView(), NOW)
    return result.member


@pytest.mark.parametrize(
    ("condition", "attributes", "expected"),
    [
        ({"attribute": "country", "op": "eq", "value": "US"}, {"country": "US"}, True),
        ({"attribute": "country", "op": "eq", "value": "US"}, {"country": "CA"}, False),
        ({"attribute": "country", "op": "eq", "value": "US"}, {}, False),
        ({"attribute": "vip", "op": "eq", "value": True}, {"vip": 1}, False),
        ({"attribute": "age", "op": "eq", "value": 30}, {"age": 30.0}, True),
        ({"attribute": "age", "op": "eq", "value": 30}, {"age": "30"}, False),
        ({"attribute": "country", "op": "neq", "value": "US"}, {"country": "CA"}, True),
        ({"attribute": "country", "op": "neq", "value": "US"}, {}, True),
        ({"attribute": "plan", "op": "in", "value": ["pro", "team"]}, {"plan": "team"}, True),
        ({"attribute": "plan", "op": "in", "value": ["pro", "team"]}, {"plan": "free"}, False),
        ({"attribute": "age", "op": "gt", "value": 30}, {"age": 31}, True),
        ({"attribute": "age", "op": "gt", "value": 30}, {"age": 30}, False),
        ({"attribute": "age", "op": "gte", "value": 30}, {"age": 30}, True),
        ({"attribute": "age", "op": "lt", "value": 30}, {"age": "10"}, False),
        ({"attribute": "age", "op": "lte", "value": 30}, {}, False),
        ({"attribute": "email", "op": "exists"}, {"email": "a@b.c"}, True),
        ({"attribute": "email", "op": "exists"}, {"email": None}, False),
        ({"attribute": "email", "op": "exists"}, {}, False),
        ({"attribute": "email", "op": "contains", "value": "@shop"}, {"email": "a@shop.io"}, True),
        ({"attribute": "tags", "op": "contains", "value": "vip"}, {"tags": ["new", "vip"]}, True),
        ({"attribute": "tags", "op": "contains", "value": "vip"}, {"tags": "not-a-list"}, False),
        (
            {"attribute": "address.country", "op": "eq", "value": "DE"},
            {"address": {"country": "DE"}},
            True,
        ),
        ({"attribute": "address.country", "op": "exists"}, {"address": "DE"}, False),
    ],
)
def test_attribute_operators(
    condition: dict[str, Any], attributes: dict[str, Any], expected: bool
) -> None:
    assert matches(condition, attributes) is expected


def test_count_window_includes_today_and_the_previous_n_minus_1_days() -> None:
    cond = {"event": "placed_order", "op": "gte", "value": 2, "within_days": 30}
    assert matches(cond, aggregates=view(placed_order={0: (1, 0), 29: (1, 0)}))
    assert not matches(cond, aggregates=view(placed_order={0: (1, 0), 30: (1, 0)}))


def test_sum_reads_the_field_series_not_the_count() -> None:
    cond = {
        "event": "placed_order",
        "measure": "sum",
        "field": "total",
        "op": "gt",
        "value": 200,
        "within_days": 90,
    }
    assert matches(cond, aggregates=view(placed_order__total={1: (1, 150.0), 80: (1, 60.0)}))
    assert not matches(cond, aggregates=view(placed_order__total={1: (1, 150.0), 95: (1, 60)}))
    # A count series alone does not satisfy a sum.
    assert not matches(cond, aggregates=view(placed_order={1: (5, 0)}))


def test_browsed_but_did_not_buy() -> None:
    cond = {
        "all": [
            {"event": "viewed_product", "within_days": 7},
            {"not": {"event": "placed_order", "within_days": 7}},
        ]
    }
    assert matches(cond, aggregates=view(viewed_product={2: (3, 0)}))
    assert not matches(cond, aggregates=view(viewed_product={2: (3, 0)}, placed_order={1: (1, 0)}))
    assert matches(cond, aggregates=view(viewed_product={2: (3, 0)}, placed_order={9: (1, 0)}))


def test_any_and_count_comparisons() -> None:
    cond = {
        "any": [
            {"attribute": "vip", "op": "eq", "value": True},
            {"event": "placed_order", "op": "eq", "value": 0, "within_days": 30},
        ]
    }
    assert matches(cond, {"vip": True}, view(placed_order={0: (1, 0)}))
    assert matches(cond, {})  # zero orders
    assert not matches(cond, {}, view(placed_order={0: (1, 0)}))


def test_compiled_metadata_drives_incremental_evaluation() -> None:
    seg = compiled(
        {
            "all": [
                {"attribute": "address.country", "op": "eq", "value": "US"},
                {"event": "placed_order", "within_days": 30},
                {
                    "not": {
                        "event": "placed_order",
                        "measure": "sum",
                        "field": "total",
                        "op": "gt",
                        "value": 10,
                        "within_days": 90,
                    }
                },
            ]
        }
    )
    assert seg.event_types == {"placed_order"}
    assert seg.attributes == {"address"}
    assert seg.windows == {
        WindowSpec("placed_order", COUNT_FIELD, 30),
        WindowSpec("placed_order", "total", 90),
    }
    assert seg.max_window_days == 90


def test_next_evaluation_is_when_the_oldest_bucket_in_any_window_expires() -> None:
    seg = compiled(
        {
            "any": [
                {"event": "placed_order", "op": "gte", "value": 2, "within_days": 30},
                {"event": "viewed_product", "within_days": 7},
            ]
        }
    )
    result = seg.evaluate(
        {}, view(placed_order={0: (1, 0), 10: (1, 0)}, viewed_product={3: (1, 0)}), NOW
    )
    assert result.member
    # viewed_product from 3 days ago leaves its 7-day window at midnight, 4 days from today.
    assert result.next_evaluation_at == datetime.combine(
        TODAY + timedelta(days=4), datetime.min.time()
    )


def test_no_scheduled_evaluation_without_windowed_data() -> None:
    seg = compiled({"event": "placed_order", "op": "eq", "value": 0, "within_days": 30})
    result = seg.evaluate({}, AggregateView(), NOW)
    assert result.member
    assert result.next_evaluation_at is None
    attr_only = compiled({"attribute": "x", "op": "exists"})
    assert attr_only.evaluate({"x": 1}, AggregateView(), NOW).next_evaluation_at is None
