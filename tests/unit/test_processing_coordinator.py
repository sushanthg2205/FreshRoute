"""Tests for FreshRoute incremental processing coordination."""

from datetime import UTC, datetime, timedelta

import pandas as pd
import pytest

from freshroute.incremental.processing_coordinator import (
    IncrementalProcessingCoordinator,
)
from freshroute.incremental.watermark_manager import WatermarkManager


@pytest.fixture
def manager(tmp_path):
    return WatermarkManager(tmp_path / "watermarks.json")


@pytest.fixture
def coordinator(manager):
    return IncrementalProcessingCoordinator(manager)


def test_successful_processing_advances_watermark(manager, coordinator):
    dataframe = pd.DataFrame(
        {
            "updated_at": [
                "2026-01-01T10:00:00Z",
                "2026-01-02T10:00:00Z",
            ]
        }
    )
    processed_rows = []

    def processor(records):
        processed_rows.extend(records["updated_at"].tolist())
        return len(records)

    result = coordinator.process("customers", dataframe, processor)

    expected_watermark = datetime(2026, 1, 2, 10, tzinfo=UTC)

    assert result.processed is True
    assert result.batch.selected_count == 2
    assert len(processed_rows) == 2
    assert result.processor_result == 2
    assert result.committed_watermark == expected_watermark
    assert manager.get_watermark("customers") == expected_watermark


def test_failed_processing_does_not_advance_watermark(manager, coordinator):
    initial_watermark = datetime(2026, 1, 1, tzinfo=UTC)
    manager.advance("customers", initial_watermark)

    dataframe = pd.DataFrame({"updated_at": ["2026-01-02T10:00:00Z"]})

    def failing_processor(records):
        raise RuntimeError("Simulated processing failure")

    with pytest.raises(RuntimeError, match="Simulated processing failure"):
        coordinator.process("customers", dataframe, failing_processor)

    assert manager.get_watermark("customers") == initial_watermark


def test_empty_batch_does_not_call_processor(manager, coordinator):
    initial_watermark = datetime(2026, 1, 2, tzinfo=UTC)
    manager.advance("customers", initial_watermark)

    dataframe = pd.DataFrame({"updated_at": ["2026-01-01T10:00:00Z"]})
    processor_called = False

    def processor(records):
        nonlocal processor_called
        processor_called = True

    result = coordinator.process("customers", dataframe, processor)

    assert result.processed is False
    assert result.batch.selected_count == 0
    assert processor_called is False
    assert result.committed_watermark == initial_watermark
    assert manager.get_watermark("customers") == initial_watermark


def test_processor_receives_only_incremental_records(manager, coordinator):
    initial_watermark = datetime(2026, 1, 2, 10, tzinfo=UTC)
    manager.advance("customers", initial_watermark)

    dataframe = pd.DataFrame(
        {
            "customer_id": [1, 2, 3],
            "updated_at": [
                "2026-01-01T10:00:00Z",
                "2026-01-02T10:00:00Z",
                "2026-01-03T10:00:00Z",
            ],
        }
    )
    captured = []

    def processor(records):
        captured.extend(records["customer_id"].tolist())

    result = coordinator.process("customers", dataframe, processor)

    assert captured == [3]
    assert result.batch.selected_count == 1


def test_lookback_replay_does_not_move_watermark_backwards(manager, coordinator):
    initial_watermark = datetime(2026, 1, 10, tzinfo=UTC)
    manager.advance("customers", initial_watermark)

    dataframe = pd.DataFrame(
        {
            "updated_at": [
                "2026-01-08T10:00:00Z",
                "2026-01-09T10:00:00Z",
            ]
        }
    )
    processed_count = []

    def processor(records):
        processed_count.append(len(records))

    result = coordinator.process(
        "customers",
        dataframe,
        processor,
        lookback=timedelta(days=2),
    )

    assert result.processed is True
    assert result.batch.selected_count == 2
    assert processed_count == [2]
    assert result.committed_watermark == initial_watermark
    assert manager.get_watermark("customers") == initial_watermark


def test_rerun_without_new_records_skips_processing(manager, coordinator):
    dataframe = pd.DataFrame({"updated_at": ["2026-01-02T10:00:00Z"]})
    call_count = 0

    def processor(records):
        nonlocal call_count
        call_count += 1

    first = coordinator.process("customers", dataframe, processor)
    second = coordinator.process("customers", dataframe, processor)

    assert first.processed is True
    assert second.processed is False
    assert call_count == 1


def test_processor_result_is_returned(manager, coordinator):
    dataframe = pd.DataFrame({"updated_at": ["2026-01-02T10:00:00Z"]})

    def processor(records):
        return {"written_rows": len(records), "status": "success"}

    result = coordinator.process("customers", dataframe, processor)

    assert result.processor_result == {
        "written_rows": 1,
        "status": "success",
    }


def test_invalid_processor_is_rejected(coordinator):
    dataframe = pd.DataFrame({"updated_at": ["2026-01-02T10:00:00Z"]})

    with pytest.raises(ValueError, match="Processor must be callable"):
        coordinator.process("customers", dataframe, None)
