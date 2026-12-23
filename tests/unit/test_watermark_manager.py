"""Tests for FreshRoute incremental watermark management."""

import json
from datetime import UTC, datetime, timedelta, timezone

import pytest

from freshroute.incremental.watermark_manager import (
    WatermarkError,
    WatermarkManager,
)


def test_new_dataset_has_no_watermark(tmp_path):
    manager = WatermarkManager(tmp_path / "watermarks.json")

    assert manager.get_watermark("customers") is None


def test_advance_creates_checkpoint(tmp_path):
    path = tmp_path / "watermarks.json"
    manager = WatermarkManager(path)
    timestamp = datetime(2026, 1, 1, tzinfo=UTC)

    result = manager.advance("customers", timestamp)

    assert result == timestamp
    assert manager.get_watermark("customers") == timestamp
    assert path.is_file()


def test_watermarks_are_independent_by_dataset(tmp_path):
    manager = WatermarkManager(tmp_path / "watermarks.json")

    customers_time = datetime(2026, 1, 1, tzinfo=UTC)
    orders_time = datetime(2026, 1, 5, tzinfo=UTC)

    manager.advance("customers", customers_time)
    manager.advance("orders", orders_time)

    assert manager.get_watermark("customers") == customers_time
    assert manager.get_watermark("orders") == orders_time


def test_watermark_is_normalized_to_utc(tmp_path):
    manager = WatermarkManager(tmp_path / "watermarks.json")

    timestamp = datetime(
        2026, 1, 1, 5, 30, tzinfo=timezone(timedelta(hours=5, minutes=30))
    )

    result = manager.advance("customers", timestamp)

    assert result == datetime(2026, 1, 1, 0, 0, tzinfo=UTC)


def test_watermark_cannot_move_backwards(tmp_path):
    manager = WatermarkManager(tmp_path / "watermarks.json")

    first = datetime(2026, 1, 5, tzinfo=UTC)
    earlier = datetime(2026, 1, 4, tzinfo=UTC)

    manager.advance("customers", first)

    with pytest.raises(WatermarkError, match="cannot move backwards"):
        manager.advance("customers", earlier)

    assert manager.get_watermark("customers") == first


def test_expected_previous_watermark_prevents_stale_update(tmp_path):
    manager = WatermarkManager(tmp_path / "watermarks.json")

    first = datetime(2026, 1, 1, tzinfo=UTC)
    second = datetime(2026, 1, 2, tzinfo=UTC)
    stale = datetime(2025, 12, 31, tzinfo=UTC)

    manager.advance("customers", first)

    with pytest.raises(WatermarkError, match="changed unexpectedly"):
        manager.advance(
            "customers",
            second,
            expected_previous=stale,
        )

    assert manager.get_watermark("customers") == first


def test_naive_timestamp_is_rejected(tmp_path):
    manager = WatermarkManager(tmp_path / "watermarks.json")

    with pytest.raises(WatermarkError, match="timezone-aware"):
        manager.advance("customers", datetime(2026, 1, 1))


def test_invalid_dataset_name_is_rejected(tmp_path):
    manager = WatermarkManager(tmp_path / "watermarks.json")

    with pytest.raises(WatermarkError, match="Dataset name"):
        manager.get_watermark("")


def test_get_all_returns_all_watermarks(tmp_path):
    manager = WatermarkManager(tmp_path / "watermarks.json")

    customers = datetime(2026, 1, 1, tzinfo=UTC)
    orders = datetime(2026, 1, 2, tzinfo=UTC)

    manager.advance("customers", customers)
    manager.advance("orders", orders)

    assert manager.get_all() == {
        "customers": customers,
        "orders": orders,
    }


def test_corrupted_checkpoint_is_rejected(tmp_path):
    path = tmp_path / "watermarks.json"
    path.write_text("{invalid json", encoding="utf-8")

    manager = WatermarkManager(path)

    with pytest.raises(WatermarkError, match="Unable to read"):
        manager.get_all()


def test_invalid_checkpoint_structure_is_rejected(tmp_path):
    path = tmp_path / "watermarks.json"
    path.write_text(
        json.dumps({"version": 2, "watermarks": {}}),
        encoding="utf-8",
    )

    manager = WatermarkManager(path)

    with pytest.raises(WatermarkError, match="invalid structure"):
        manager.get_all()
