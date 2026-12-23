"""Tests for the FreshRoute checkpoint-based streaming consumer."""

import sqlite3
from pathlib import Path

import pytest

from freshroute.ingestion.stream_consumer import (
    StreamConsumerError,
    consume_stream,
    get_consumer_status,
)
from freshroute.ingestion.stream_event import StreamEvent


def write_events(path: Path, count: int = 5) -> list[str]:
    """Write test events to a JSONL file and return their IDs."""
    event_ids = []

    with path.open("w", encoding="utf-8") as stream_file:
        for index in range(count):
            event_id = f"EVT{index + 1:03d}"
            event_ids.append(event_id)

            event = StreamEvent(
                event_id=event_id,
                event_type="ORDER_STATUS_CHANGED",
                entity_type="ORDER",
                entity_id=f"ORD{index + 1:03d}",
                event_timestamp="2025-12-20T19:21:03Z",
                source="TEST",
                payload={"status": "CONFIRMED"},
            )
            stream_file.write(event.to_json() + "\n")

    return event_ids


def test_consumer_processes_all_events(tmp_path: Path):
    source = tmp_path / "events.jsonl"
    database = tmp_path / "consumer.db"
    write_events(source, count=5)

    summary = consume_stream(source, database, batch_size=2)

    assert summary["events_read"] == 5
    assert summary["events_inserted"] == 5
    assert summary["batches_committed"] == 3
    assert summary["next_line_number"] == 6
    assert summary["total_processed_events"] == 5


def test_consumer_saves_events_in_sqlite(tmp_path: Path):
    source = tmp_path / "events.jsonl"
    database = tmp_path / "consumer.db"
    write_events(source, count=3)

    consume_stream(source, database)

    with sqlite3.connect(database) as connection:
        count = connection.execute("SELECT COUNT(*) FROM processed_events").fetchone()[
            0
        ]

    assert count == 3


def test_second_run_does_not_reprocess_events(tmp_path: Path):
    source = tmp_path / "events.jsonl"
    database = tmp_path / "consumer.db"
    write_events(source, count=5)

    first = consume_stream(source, database)
    second = consume_stream(source, database)

    assert first["events_inserted"] == 5
    assert second["events_read"] == 0
    assert second["events_inserted"] == 0
    assert second["total_processed_events"] == 5


def test_consumer_resumes_from_checkpoint(tmp_path: Path):
    source = tmp_path / "events.jsonl"
    database = tmp_path / "consumer.db"
    write_events(source, count=5)

    first = consume_stream(source, database, max_events=2)
    second = consume_stream(source, database, max_events=3)

    assert first["events_read"] == 2
    assert first["next_line_number"] == 3
    assert second["events_read"] == 3
    assert second["events_inserted"] == 3
    assert second["next_line_number"] == 6
    assert second["total_processed_events"] == 5


def test_invalid_event_does_not_advance_its_batch_checkpoint(
    tmp_path: Path,
):
    source = tmp_path / "events.jsonl"
    database = tmp_path / "consumer.db"
    event_ids = write_events(source, count=2)

    lines = source.read_text(encoding="utf-8").splitlines()
    source.write_text(
        lines[0] + "\n" + '{"invalid": true}\n',
        encoding="utf-8",
    )

    with pytest.raises(StreamConsumerError, match="Invalid event"):
        consume_stream(source, database, batch_size=2)

    status = get_consumer_status(database)

    assert status["next_line_number"] == 1
    assert status["stored_event_count"] == 0
    assert status["checkpoint_processed_count"] == 0
    assert event_ids[0] == "EVT001"


def test_consumer_rejects_a_different_source_file(tmp_path: Path):
    source = tmp_path / "events.jsonl"
    other_source = tmp_path / "other_events.jsonl"
    database = tmp_path / "consumer.db"

    write_events(source, count=2)
    write_events(other_source, count=2)

    consume_stream(source, database)

    with pytest.raises(StreamConsumerError, match="different input file"):
        consume_stream(other_source, database)


def test_consumer_rejects_replaced_stream(tmp_path: Path):
    source = tmp_path / "events.jsonl"
    database = tmp_path / "consumer.db"

    write_events(source, count=2)
    consume_stream(source, database)

    replacement = StreamEvent(
        event_id="REPLACED001",
        event_type="ORDER_CREATED",
        entity_type="ORDER",
        entity_id="ORD999",
        event_timestamp="2025-12-20T19:21:03Z",
        source="TEST",
        payload={},
    )
    source.write_text(replacement.to_json() + "\n", encoding="utf-8")

    with pytest.raises(StreamConsumerError, match="first event ID"):
        consume_stream(source, database)


def test_consumer_rejects_missing_input(tmp_path: Path):
    with pytest.raises(StreamConsumerError, match="does not exist"):
        consume_stream(
            tmp_path / "missing.jsonl",
            tmp_path / "consumer.db",
        )


def test_consumer_rejects_invalid_batch_size(tmp_path: Path):
    source = tmp_path / "events.jsonl"
    write_events(source)

    with pytest.raises(StreamConsumerError, match="batch_size"):
        consume_stream(
            source,
            tmp_path / "consumer.db",
            batch_size=0,
        )


def test_consumer_rejects_invalid_max_events(tmp_path: Path):
    source = tmp_path / "events.jsonl"
    write_events(source)

    with pytest.raises(StreamConsumerError, match="max_events"):
        consume_stream(
            source,
            tmp_path / "consumer.db",
            max_events=0,
        )


def test_status_reports_checkpoint_and_event_count(tmp_path: Path):
    source = tmp_path / "events.jsonl"
    database = tmp_path / "consumer.db"
    write_events(source, count=4)

    consume_stream(source, database, max_events=2)

    status = get_consumer_status(database)

    assert status["next_line_number"] == 3
    assert status["last_event_id"] == "EVT002"
    assert status["checkpoint_processed_count"] == 2
    assert status["stored_event_count"] == 2


def test_status_rejects_missing_database(tmp_path: Path):
    with pytest.raises(StreamConsumerError, match="does not exist"):
        get_consumer_status(tmp_path / "missing.db")
