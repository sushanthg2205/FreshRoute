"""Tests for FreshRoute incremental change detection."""

from datetime import UTC, datetime, timedelta

import pandas as pd
import pytest

from freshroute.incremental.change_detector import (
    IncrementalChangeDetector,
    IncrementalDetectionError,
)


@pytest.fixture
def detector():
    return IncrementalChangeDetector()


def test_initial_detection_selects_all_records(detector):
    dataframe = pd.DataFrame(
        {
            "updated_at": [
                "2026-01-01T10:00:00Z",
                "2026-01-02T10:00:00Z",
            ]
        }
    )

    result = detector.detect("customers", dataframe)

    assert result.input_count == 2
    assert result.selected_count == 2
    assert result.candidate_watermark == datetime(2026, 1, 2, 10, tzinfo=UTC)


def test_only_new_records_are_selected(detector):
    dataframe = pd.DataFrame(
        {
            "updated_at": [
                "2026-01-01T10:00:00Z",
                "2026-01-02T10:00:00Z",
                "2026-01-03T10:00:00Z",
            ]
        }
    )
    watermark = datetime(2026, 1, 2, 10, tzinfo=UTC)

    result = detector.detect("customers", dataframe, watermark)

    assert result.selected_count == 1
    assert result.records.iloc[0]["updated_at"] == "2026-01-03T10:00:00Z"


def test_lookback_includes_late_arriving_records(detector):
    dataframe = pd.DataFrame(
        {
            "updated_at": [
                "2026-01-07T10:00:00Z",
                "2026-01-08T10:00:00Z",
                "2026-01-09T10:00:00Z",
                "2026-01-10T10:00:00Z",
            ]
        }
    )
    watermark = datetime(2026, 1, 10, tzinfo=UTC)

    result = detector.detect(
        "customers",
        dataframe,
        watermark,
        lookback=timedelta(days=2),
    )

    assert result.selected_count == 3
    assert result.records["updated_at"].tolist() == [
        "2026-01-08T10:00:00Z",
        "2026-01-09T10:00:00Z",
        "2026-01-10T10:00:00Z",
    ]


def test_records_outside_lookback_are_excluded(detector):
    dataframe = pd.DataFrame(
        {
            "updated_at": [
                "2026-01-01T10:00:00Z",
                "2026-01-05T10:00:00Z",
            ]
        }
    )
    watermark = datetime(2026, 1, 10, tzinfo=UTC)

    result = detector.detect(
        "customers",
        dataframe,
        watermark,
        lookback=timedelta(days=2),
    )

    assert result.selected_count == 0
    assert result.candidate_watermark == watermark


def test_candidate_watermark_never_moves_backwards(detector):
    dataframe = pd.DataFrame({"updated_at": ["2026-01-08T10:00:00Z"]})
    watermark = datetime(2026, 1, 10, tzinfo=UTC)

    result = detector.detect(
        "customers",
        dataframe,
        watermark,
        lookback=timedelta(days=3),
    )

    assert result.selected_count == 1
    assert result.candidate_watermark == watermark


def test_empty_dataframe_preserves_existing_watermark(detector):
    dataframe = pd.DataFrame({"updated_at": pd.Series(dtype="str")})
    watermark = datetime(2026, 1, 10, tzinfo=UTC)

    result = detector.detect("customers", dataframe, watermark)

    assert result.selected_count == 0
    assert result.candidate_watermark == watermark


def test_invalid_timestamp_is_rejected(detector):
    dataframe = pd.DataFrame({"updated_at": ["not-a-date"]})

    with pytest.raises(IncrementalDetectionError, match="invalid"):
        detector.detect("customers", dataframe)


def test_missing_timestamp_column_is_rejected(detector):
    dataframe = pd.DataFrame({"customer_id": [1]})

    with pytest.raises(IncrementalDetectionError, match="missing timestamp"):
        detector.detect("customers", dataframe)


def test_unsupported_dataset_is_rejected(detector):
    dataframe = pd.DataFrame({"updated_at": ["2026-01-01T00:00:00Z"]})

    with pytest.raises(IncrementalDetectionError, match="Unsupported dataset"):
        detector.detect("unknown_dataset", dataframe)


def test_naive_watermark_is_rejected(detector):
    dataframe = pd.DataFrame({"updated_at": ["2026-01-01T00:00:00Z"]})
    watermark = datetime(2026, 1, 1)

    with pytest.raises(IncrementalDetectionError, match="timezone-aware"):
        detector.detect("customers", dataframe, watermark)


def test_detection_does_not_change_existing_watermark(detector):
    dataframe = pd.DataFrame({"updated_at": ["2026-01-12T00:00:00Z"]})
    watermark = datetime(2026, 1, 10, tzinfo=UTC)

    result = detector.detect("customers", dataframe, watermark)

    assert result.previous_watermark == watermark
    assert result.candidate_watermark > watermark
    assert watermark == datetime(2026, 1, 10, tzinfo=UTC)
