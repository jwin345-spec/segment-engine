from __future__ import annotations

from pathlib import Path
from typing import Any

import pytest
from pydantic import ValidationError

from segment_engine.dsl import (
    MAX_DEPTH,
    AllOf,
    EventCondition,
    NotOf,
    SegmentDefinition,
)


def parse(condition: Any, **extra: Any) -> SegmentDefinition:
    return SegmentDefinition.model_validate(
        {"id": "s1", "name": "Segment", "condition": condition, **extra}
    )


def error_text(condition: Any, **extra: Any) -> str:
    with pytest.raises(ValidationError) as info:
        parse(condition, **extra)
    return str(info.value)


def test_parses_the_readme_examples() -> None:
    repeat = parse({"event": "placed_order", "op": "gte", "value": 2, "within_days": 30})
    big_spender = parse(
        {
            "event": "placed_order",
            "measure": "sum",
            "field": "total",
            "op": "gt",
            "value": 200,
            "within_days": 90,
        }
    )
    browsed_not_bought = parse(
        {
            "all": [
                {"event": "viewed_product", "within_days": 7},
                {"not": {"event": "placed_order", "within_days": 7}},
            ]
        }
    )
    assert isinstance(repeat.condition, EventCondition)
    assert repeat.condition.measure == "count"
    assert isinstance(big_spender.condition, EventCondition)
    assert big_spender.condition.field == "total"
    assert isinstance(browsed_not_bought.condition, AllOf)
    assert isinstance(browsed_not_bought.condition.all[1], NotOf)


def test_event_condition_defaults_mean_at_least_one() -> None:
    cond = parse({"event": "viewed_product", "within_days": 7}).condition
    assert isinstance(cond, EventCondition)
    assert (cond.measure, cond.op, cond.value) == ("count", "gte", 1)


def test_round_trips_through_json_with_the_not_alias() -> None:
    original = parse(
        {
            "any": [
                {"attribute": "plan", "op": "in", "value": ["pro", "team"]},
                {"not": {"attribute": "email", "op": "exists"}},
            ]
        },
        description="d",
    )
    stored = original.to_json()
    assert stored["condition"]["any"][1] == {"not": {"attribute": "email", "op": "exists"}}
    assert SegmentDefinition.model_validate(stored) == original


def test_condition_without_a_known_key_is_rejected_clearly() -> None:
    text = error_text({"evnt": "placed_order", "within_days": 7})
    assert "a condition needs one of the keys: all, any, not, attribute, event" in text


def test_unknown_keys_are_rejected() -> None:
    text = error_text({"event": "placed_order", "within_days": 7, "windw": 3})
    assert "windw" in text
    assert "Extra inputs are not permitted" in text


@pytest.mark.parametrize(
    ("condition", "message"),
    [
        ({"event": "placed_order", "measure": "sum", "within_days": 30}, "'sum' needs a 'field'"),
        (
            {"event": "placed_order", "field": "total", "within_days": 30},
            "'count' does not take a 'field'",
        ),
        (
            {"event": "placed_order", "value": 1.5, "within_days": 30},
            "non-negative whole number",
        ),
        ({"event": "placed_order", "value": -1, "within_days": 30}, "non-negative whole number"),
        ({"event": "placed_order", "within_days": 0}, "greater than or equal to 1"),
        ({"event": "placed_order", "within_days": 366}, "less than or equal to 365"),
        ({"event": "placed_order"}, "within_days"),
        ({"event": "placed_order", "op": "neq", "within_days": 5}, "op"),
        ({"attribute": "country", "op": "in", "value": "US"}, "'in' needs a non-empty list"),
        ({"attribute": "country", "op": "in", "value": []}, "'in' needs a non-empty list"),
        ({"attribute": "age", "op": "gt", "value": "30"}, "'gt' needs a numeric value"),
        ({"attribute": "age", "op": "gt", "value": True}, "'gt' needs a numeric value"),
        ({"attribute": "email", "op": "exists", "value": True}, "'exists' takes no value"),
        ({"attribute": "plan", "op": "eq", "value": ["a"]}, "'eq' needs a single"),
        ({"attribute": "plan", "op": "eq"}, "'eq' needs a single"),
        ({"attribute": "plan", "op": "like", "value": "a"}, "op"),
        ({"attribute": "d", "op": "in_last_days"}, "whole number of days"),
        ({"attribute": "d", "op": "in_last_days", "value": 0}, "whole number of days"),
        ({"attribute": "d", "op": "in_last_days", "value": 1.5}, "whole number of days"),
        ({"attribute": "d", "op": "at_least_days_ago", "value": True}, "whole number of days"),
        ({"attribute": "d", "op": "at_least_days_ago", "value": "7"}, "whole number of days"),
        ({"attribute": "d", "op": "at_least_days_ago", "value": 36_501}, "whole number of days"),
        ({"attribute": "bad path!", "op": "exists"}, "attribute"),
        ({"all": []}, "at least 1 item"),
    ],
)
def test_invalid_conditions(condition: dict[str, Any], message: str) -> None:
    assert message in error_text(condition)


def test_error_location_points_into_the_tree() -> None:
    with pytest.raises(ValidationError) as info:
        parse({"all": [{"attribute": "x", "op": "exists"}, {"event": "e", "within_days": 0}]})
    [error] = info.value.errors()
    assert error["loc"][:4] == ("condition", "all", "all", 1)
    assert error["loc"][-1] == "within_days"


def test_rejects_trees_that_are_too_deep() -> None:
    node: dict[str, Any] = {"attribute": "x", "op": "exists"}
    for _ in range(MAX_DEPTH):
        node = {"not": node}
    assert "levels deep" in error_text(node)


def test_rejects_trees_with_too_many_nodes() -> None:
    leaves = [{"attribute": f"a{i}", "op": "exists"} for i in range(60)]
    assert "nodes (max 100)" in error_text({"any": [{"all": leaves}, {"all": leaves}]})


@pytest.mark.parametrize("segment_id", ["", "Has Caps", "-leading", "x" * 65])
def test_segment_id_must_be_a_slug(segment_id: str) -> None:
    with pytest.raises(ValidationError):
        SegmentDefinition.model_validate(
            {"id": segment_id, "name": "n", "condition": {"attribute": "x", "op": "exists"}}
        )


@pytest.mark.parametrize(
    "path", sorted((Path(__file__).parent.parent / "examples").glob("*.json")), ids=lambda p: p.stem
)
def test_example_definitions_are_valid(path: Path) -> None:
    definition = SegmentDefinition.model_validate_json(path.read_bytes())
    assert definition.id == path.stem
