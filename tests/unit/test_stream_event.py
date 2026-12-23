"""Tests for FreshRoute streaming event models."""

from datetime import UTC, datetime

import pytest
from pydantic import ValidationError

from freshroute.ingestion.stream_event import StreamEvent


def test_create_stream_event():
    event = StreamEvent.create(
        event_type="ORDER_CREATED",
        entity_type="ORDER",
        entity_id="ORD000001",
        payload={"total_amount": 1250.50},
        event_timestamp=datetime(2026, 12, 23, tzinfo=UTC),
    )

    assert event.event_type == "ORDER_CREATED"
    assert event.entity_id == "ORD000001"
    assert event.payload["total_amount"] == 1250.50
    assert event.event_timestamp.tzinfo == UTC


def test_event_id_is_deterministic_for_same_content():
    timestamp = datetime(2026, 12, 23, tzinfo=UTC)

    first = StreamEvent.create(
        event_type="ORDER_CREATED",
        entity_type="ORDER",
        entity_id="ORD000001",
        payload={"amount": 100},
        event_timestamp=timestamp,
    )

    second = StreamEvent.create(
        event_type="ORDER_CREATED",
        entity_type="ORDER",
        entity_id="ORD000001",
        payload={"amount": 100},
        event_timestamp=timestamp,
    )

    assert first.event_id == second.event_id


def test_different_payload_creates_different_event_id():
    timestamp = datetime(2026, 12, 23, tzinfo=UTC)

    first = StreamEvent.create(
        event_type="ORDER_UPDATED",
        entity_type="ORDER",
        entity_id="ORD000001",
        payload={"amount": 100},
        event_timestamp=timestamp,
    )

    second = StreamEvent.create(
        event_type="ORDER_UPDATED",
        entity_type="ORDER",
        entity_id="ORD000001",
        payload={"amount": 200},
        event_timestamp=timestamp,
    )

    assert first.event_id != second.event_id


def test_event_json_round_trip():
    event = StreamEvent.create(
        event_type="DELIVERY_STATUS_CHANGED",
        entity_type="DELIVERY",
        entity_id="DEL000001",
        payload={"status": "DELIVERED"},
        event_timestamp=datetime(2026, 12, 23, tzinfo=UTC),
    )

    restored = StreamEvent.from_json(event.to_json())

    assert restored == event


def test_naive_timestamp_is_rejected():
    with pytest.raises(ValidationError, match="timezone"):
        StreamEvent(
            event_id="EVENT001",
            event_type="ORDER_CREATED",
            entity_type="ORDER",
            entity_id="ORD000001",
            event_timestamp=datetime(2026, 12, 23),
            payload={},
        )


def test_extra_fields_are_rejected():
    with pytest.raises(ValidationError):
        StreamEvent(
            event_id="EVENT001",
            event_type="ORDER_CREATED",
            entity_type="ORDER",
            entity_id="ORD000001",
            event_timestamp=datetime(2026, 12, 23, tzinfo=UTC),
            payload={},
            unexpected_field="not allowed",
        )
