"""Tests for the FreshRoute CDC event model."""

import json
from datetime import UTC, datetime

import pytest
from pydantic import ValidationError

from freshroute.cdc.cdc_event import CDCEvent, CDCEventError


def make_event(**overrides: object) -> CDCEvent:
    """Build a valid event for individual tests."""
    values: dict[str, object] = {
        "event_id": "CDC001",
        "operation": "INSERT",
        "entity_type": "customer",
        "entity_id": "CUST001",
        "event_timestamp": "2026-12-23T10:00:00+05:30",
        "source": "freshroute_source",
        "payload": {"customer_name": "Alex", "city": "Hyderabad"},
    }
    values.update(overrides)
    return CDCEvent(**values)


def test_valid_insert_event_is_created() -> None:
    event = make_event()

    assert event.event_id == "CDC001"
    assert event.operation == "INSERT"
    assert event.entity_type == "customer"
    assert event.entity_id == "CUST001"
    assert event.payload["city"] == "Hyderabad"


def test_operation_is_normalized_to_uppercase() -> None:
    event = make_event(operation=" update ")

    assert event.operation == "UPDATE"


def test_timestamp_is_normalized_to_utc() -> None:
    event = make_event()

    assert event.event_timestamp == datetime(2026, 12, 23, 4, 30, tzinfo=UTC)


def test_naive_timestamp_is_rejected() -> None:
    with pytest.raises(ValidationError, match="must include a timezone"):
        make_event(event_timestamp="2026-12-23T10:00:00")


@pytest.mark.parametrize(
    "field",
    ["event_id", "entity_type", "entity_id", "source"],
)
def test_blank_required_text_is_rejected(field: str) -> None:
    with pytest.raises(ValidationError):
        make_event(**{field: "   "})


@pytest.mark.parametrize("operation", ["INSERT", "UPDATE"])
def test_insert_and_update_require_payload(operation: str) -> None:
    with pytest.raises(ValidationError, match="non-empty payload"):
        make_event(operation=operation, payload={})


def test_delete_event_allows_empty_payload() -> None:
    event = make_event(operation="DELETE", payload={})

    assert event.operation == "DELETE"
    assert event.payload == {}


def test_unsupported_operation_is_rejected() -> None:
    with pytest.raises(ValidationError):
        make_event(operation="MERGE")


def test_extra_fields_are_rejected() -> None:
    with pytest.raises(ValidationError, match="Extra inputs are not permitted"):
        make_event(unexpected_field="not allowed")


def test_event_is_immutable() -> None:
    event = make_event()

    with pytest.raises(ValidationError):
        event.entity_id = "CUST999"  # type: ignore[misc]


def test_event_serialization_round_trip() -> None:
    original = make_event()

    serialized = original.to_json()
    restored = CDCEvent.from_json(serialized)

    assert restored == original


def test_serialized_event_contains_expected_fields() -> None:
    event = make_event()

    payload = json.loads(event.to_json())

    assert payload["event_id"] == "CDC001"
    assert payload["operation"] == "INSERT"
    assert payload["entity_id"] == "CUST001"
    assert payload["event_timestamp"] == "2026-12-23T04:30:00Z"


@pytest.mark.parametrize("value", ["", "   ", "{invalid json"])
def test_invalid_json_is_rejected(value: str) -> None:
    with pytest.raises(CDCEventError):
        CDCEvent.from_json(value)


def test_json_with_invalid_event_data_is_rejected() -> None:
    value = json.dumps(
        {
            "event_id": "CDC002",
            "operation": "INSERT",
            "entity_type": "customer",
            "entity_id": "CUST002",
            "event_timestamp": "2026-12-23T10:00:00",
            "source": "freshroute_source",
            "payload": {"city": "Hyderabad"},
        }
    )

    with pytest.raises(CDCEventError):
        CDCEvent.from_json(value)
