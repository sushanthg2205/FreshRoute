"""Tests for the FreshRoute streaming event producer."""

import json
from pathlib import Path

import pytest

from freshroute.ingestion.stream_producer import (
    StreamProducerError,
    produce_delivery_events,
)

CSV_HEADER = (
    "event_id,order_id,partner_id,event_type,event_timestamp,event_city,event_source\n"
)

CSV_ROWS = (
    "EVT001,ORD001,PARTNER001,ORDER_PLACED,"
    "2025-12-20T19:21:03,Jaipur,STORE_SYSTEM\n"
    "EVT002,ORD001,,ORDER_CONFIRMED,"
    "2025-12-20T19:26:03,Jaipur,STORE_SYSTEM\n"
)


def create_source_file(
    tmp_path: Path,
    content: str = CSV_HEADER + CSV_ROWS,
) -> Path:
    """Create a temporary delivery events CSV."""
    source = tmp_path / "delivery_events.csv"
    source.write_text(content, encoding="utf-8")
    return source


def test_produces_jsonl_events(tmp_path: Path):
    source = create_source_file(tmp_path)
    output = tmp_path / "stream" / "events.jsonl"

    summary = produce_delivery_events(source, output)

    lines = output.read_text(encoding="utf-8").splitlines()

    assert summary["events_written"] == 2
    assert len(lines) == 2

    first_event = json.loads(lines[0])
    assert first_event["event_id"] == "EVT001"
    assert first_event["event_type"] == "ORDER_PLACED"
    assert first_event["entity_type"] == "ORDER"
    assert first_event["entity_id"] == "ORD001"
    assert first_event["event_timestamp"].endswith(("Z", "+00:00"))


def test_preserves_original_event_ids(tmp_path: Path):
    source = create_source_file(tmp_path)
    output = tmp_path / "events.jsonl"

    produce_delivery_events(source, output)

    events = [
        json.loads(line) for line in output.read_text(encoding="utf-8").splitlines()
    ]

    assert [event["event_id"] for event in events] == ["EVT001", "EVT002"]


def test_blank_partner_id_becomes_null(tmp_path: Path):
    source = create_source_file(tmp_path)
    output = tmp_path / "events.jsonl"

    produce_delivery_events(source, output)

    events = [
        json.loads(line) for line in output.read_text(encoding="utf-8").splitlines()
    ]

    assert events[1]["payload"]["partner_id"] is None


def test_limit_restricts_number_of_events(tmp_path: Path):
    source = create_source_file(tmp_path)
    output = tmp_path / "events.jsonl"

    summary = produce_delivery_events(source, output, limit=1)

    lines = output.read_text(encoding="utf-8").splitlines()

    assert summary["events_written"] == 1
    assert len(lines) == 1


def test_missing_input_file_is_rejected(tmp_path: Path):
    with pytest.raises(StreamProducerError, match="does not exist"):
        produce_delivery_events(
            tmp_path / "missing.csv",
            tmp_path / "events.jsonl",
        )


def test_missing_required_column_is_rejected(tmp_path: Path):
    source = create_source_file(
        tmp_path,
        "event_id,order_id,event_type\nEVT001,ORD001,ORDER_PLACED\n",
    )

    with pytest.raises(StreamProducerError, match="missing required columns"):
        produce_delivery_events(source, tmp_path / "events.jsonl")


def test_duplicate_event_ids_are_rejected(tmp_path: Path):
    duplicate_rows = (
        "EVT001,ORD001,PARTNER001,ORDER_PLACED,"
        "2025-12-20T19:21:03,Jaipur,STORE_SYSTEM\n"
        "EVT001,ORD002,PARTNER002,ORDER_CONFIRMED,"
        "2025-12-20T19:26:03,Jaipur,STORE_SYSTEM\n"
    )
    source = create_source_file(tmp_path, CSV_HEADER + duplicate_rows)

    with pytest.raises(StreamProducerError, match="Duplicate event_id"):
        produce_delivery_events(source, tmp_path / "events.jsonl")


def test_invalid_timestamp_is_rejected(tmp_path: Path):
    invalid_row = (
        "EVT001,ORD001,PARTNER001,ORDER_PLACED,not-a-timestamp,Jaipur,STORE_SYSTEM\n"
    )
    source = create_source_file(tmp_path, CSV_HEADER + invalid_row)

    with pytest.raises(StreamProducerError, match="Invalid timestamp"):
        produce_delivery_events(source, tmp_path / "events.jsonl")


def test_zero_limit_is_rejected(tmp_path: Path):
    source = create_source_file(tmp_path)

    with pytest.raises(StreamProducerError, match="greater than zero"):
        produce_delivery_events(source, tmp_path / "events.jsonl", limit=0)


def test_empty_csv_is_rejected(tmp_path: Path):
    source = create_source_file(tmp_path, CSV_HEADER)

    with pytest.raises(StreamProducerError, match="no delivery events"):
        produce_delivery_events(source, tmp_path / "events.jsonl")
