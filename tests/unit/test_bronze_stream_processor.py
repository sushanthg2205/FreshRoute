"""Tests for the FreshRoute streaming Bronze processor."""

import hashlib
import json
from datetime import UTC, datetime
from pathlib import Path

import pyarrow.parquet as pq
import pytest

from freshroute.bronze.stream_processor import (
    BronzeStreamError,
    process_bronze_stream,
)
from freshroute.ingestion.stream_event import StreamEvent


def _create_events(count: int) -> list[StreamEvent]:
    """Create deterministic test events."""
    events = []

    for index in range(count):
        events.append(
            StreamEvent(
                event_id=f"EVT{index + 1:06d}",
                event_type="ORDER_PLACED",
                entity_type="ORDER",
                entity_id=f"ORD{index + 1:06d}",
                event_timestamp=datetime(
                    2026,
                    1,
                    1,
                    10,
                    index,
                    tzinfo=UTC,
                ),
                source="TEST_SOURCE",
                payload={
                    "partner_id": None,
                    "event_city": "Hyderabad",
                    "event_source": "TEST_SOURCE",
                },
            )
        )

    return events


def _create_stream(path: Path, count: int = 3) -> Path:
    """Create a JSONL test stream."""
    path.parent.mkdir(parents=True, exist_ok=True)

    events = _create_events(count)

    path.write_text(
        "".join(f"{event.to_json()}\n" for event in events),
        encoding="utf-8",
    )

    return path


def _run_processor(
    input_path: Path,
    output_root: Path,
    manifest_path: Path,
    **kwargs: object,
) -> dict:
    """Run the streaming Bronze processor with test paths."""
    return process_bronze_stream(
        input_path=input_path,
        output_root=output_root,
        manifest_path=manifest_path,
        **kwargs,
    )


def test_stream_processor_creates_enriched_parquet(
    tmp_path: Path,
) -> None:
    """The processor writes event data and Bronze metadata."""
    input_path = _create_stream(tmp_path / "events.jsonl")
    output_root = tmp_path / "output"
    manifest_path = tmp_path / "checkpoint.json"

    result = _run_processor(
        input_path,
        output_root,
        manifest_path,
        batch_size=2,
    )

    assert result["events_read"] == 3
    assert result["total_processed_events"] == 3
    assert result["batches_written"] == 2

    manifest = json.loads(manifest_path.read_text(encoding="utf-8"))

    assert manifest["processed_count"] == 3
    assert manifest["next_line_number"] == 4
    assert len(manifest["records"]) == 2

    first_record = manifest["records"][0]
    parquet_path = output_root / first_record["parquet_file"]
    table = pq.read_table(parquet_path)

    assert table.num_rows == 2

    required_columns = {
        "event_id",
        "event_type",
        "entity_type",
        "entity_id",
        "event_timestamp",
        "source",
        "payload_json",
        "_source_file",
        "_source_sha256",
        "_ingestion_run_id",
        "_ingested_at_utc",
        "_record_source",
        "_source_line_number",
    }

    assert required_columns.issubset(set(table.column_names))
    assert set(table["_record_source"].to_pylist()) == {"streaming"}
    assert table["event_id"].to_pylist() == ["EVT000001", "EVT000002"]
    assert table["_source_line_number"].to_pylist() == [1, 2]

    payload = json.loads(table["payload_json"][0].as_py())
    assert payload["event_city"] == "Hyderabad"


def test_stream_processor_is_idempotent(
    tmp_path: Path,
) -> None:
    """A completed stream is not written again."""
    input_path = _create_stream(tmp_path / "events.jsonl")
    output_root = tmp_path / "output"
    manifest_path = tmp_path / "checkpoint.json"

    first_result = _run_processor(
        input_path,
        output_root,
        manifest_path,
        batch_size=2,
    )

    second_result = _run_processor(
        input_path,
        output_root,
        manifest_path,
        batch_size=2,
    )

    assert first_result["total_processed_events"] == 3
    assert second_result["events_read"] == 0
    assert second_result["batches_written"] == 0
    assert second_result["total_processed_events"] == 3
    assert second_result["parquet_files"] == 2


def test_stream_processor_resumes_from_checkpoint(
    tmp_path: Path,
) -> None:
    """Processing resumes after a limited first execution."""
    input_path = _create_stream(tmp_path / "events.jsonl", count=5)
    output_root = tmp_path / "output"
    manifest_path = tmp_path / "checkpoint.json"

    first_result = _run_processor(
        input_path,
        output_root,
        manifest_path,
        batch_size=2,
        max_events=2,
    )

    assert first_result["events_read"] == 2
    assert first_result["next_line_number"] == 3

    second_result = _run_processor(
        input_path,
        output_root,
        manifest_path,
        batch_size=2,
    )

    assert second_result["events_read"] == 3
    assert second_result["total_processed_events"] == 5
    assert second_result["next_line_number"] == 6

    manifest = json.loads(manifest_path.read_text(encoding="utf-8"))
    assert manifest["processed_count"] == 5
    assert len(manifest["records"]) == 3


def test_stream_processor_rejects_changed_source(
    tmp_path: Path,
) -> None:
    """A source file changed after checkpoint creation is rejected."""
    input_path = _create_stream(tmp_path / "events.jsonl")
    output_root = tmp_path / "output"
    manifest_path = tmp_path / "checkpoint.json"

    _run_processor(
        input_path,
        output_root,
        manifest_path,
        batch_size=2,
        max_events=2,
    )

    input_path.write_text(
        input_path.read_text(encoding="utf-8") + _create_events(1)[0].to_json() + "\n",
        encoding="utf-8",
    )

    with pytest.raises(BronzeStreamError, match="checksum"):
        _run_processor(
            input_path,
            output_root,
            manifest_path,
            batch_size=2,
        )


def test_stream_processor_rejects_invalid_jsonl(
    tmp_path: Path,
) -> None:
    """An invalid JSONL event produces a clear error."""
    input_path = tmp_path / "events.jsonl"
    events = _create_events(1)

    input_path.write_text(
        f"{events[0].to_json()}\n{{invalid json}}\n",
        encoding="utf-8",
    )

    with pytest.raises(BronzeStreamError, match="Invalid event at line 2"):
        _run_processor(
            input_path,
            tmp_path / "output",
            tmp_path / "checkpoint.json",
            batch_size=1,
        )


def test_stream_processor_rejects_empty_stream(
    tmp_path: Path,
) -> None:
    """An empty input stream is rejected."""
    input_path = tmp_path / "events.jsonl"
    input_path.write_text("", encoding="utf-8")

    with pytest.raises(BronzeStreamError, match="empty"):
        _run_processor(
            input_path,
            tmp_path / "output",
            tmp_path / "checkpoint.json",
        )


def test_stream_processor_rejects_missing_input(
    tmp_path: Path,
) -> None:
    """A missing source stream is rejected."""
    with pytest.raises(BronzeStreamError, match="does not exist"):
        _run_processor(
            tmp_path / "missing.jsonl",
            tmp_path / "output",
            tmp_path / "checkpoint.json",
        )


def test_stream_processor_rejects_invalid_batch_size(
    tmp_path: Path,
) -> None:
    """A non-positive batch size is rejected."""
    input_path = _create_stream(tmp_path / "events.jsonl")

    with pytest.raises(BronzeStreamError, match="batch_size"):
        _run_processor(
            input_path,
            tmp_path / "output",
            tmp_path / "checkpoint.json",
            batch_size=0,
        )


def test_stream_processor_rejects_invalid_max_events(
    tmp_path: Path,
) -> None:
    """A non-positive event limit is rejected."""
    input_path = _create_stream(tmp_path / "events.jsonl")

    with pytest.raises(BronzeStreamError, match="max_events"):
        _run_processor(
            input_path,
            tmp_path / "output",
            tmp_path / "checkpoint.json",
            max_events=0,
        )


def test_stream_manifest_contains_source_checksum(
    tmp_path: Path,
) -> None:
    """The manifest records the complete source file checksum."""
    input_path = _create_stream(tmp_path / "events.jsonl")
    output_root = tmp_path / "output"
    manifest_path = tmp_path / "checkpoint.json"

    _run_processor(
        input_path,
        output_root,
        manifest_path,
        batch_size=2,
    )

    expected_hash = hashlib.sha256(input_path.read_bytes()).hexdigest()
    manifest = json.loads(manifest_path.read_text(encoding="utf-8"))

    assert manifest["source_sha256"] == expected_hash

    for record in manifest["records"]:
        parquet_path = output_root / record["parquet_file"]
        assert parquet_path.is_file()
        assert record["row_count"] > 0
