"""Tests for the FreshRoute CDC event generator."""

import json
from pathlib import Path

import pandas as pd
import pytest

from freshroute.cdc.cdc_event import CDCEvent
from freshroute.cdc.cdc_event_generator import (
    CDCGeneratorError,
    generate_cdc_events,
)


@pytest.fixture
def silver_fixture(tmp_path: Path) -> tuple[Path, Path]:
    """Create small Silver Parquet datasets and a manifest."""
    silver_root = tmp_path / "silver"
    records = []

    datasets = {
        "customers": pd.DataFrame(
            {
                "customer_id": ["C001", "C002", "C003"],
                "customer_name": ["A", "B", "C"],
                "email": [
                    "a@example.com",
                    "b@example.com",
                    "c@example.com",
                ],
                "city": ["Pune", "Delhi", "Mumbai"],
                "updated_at": pd.to_datetime(
                    ["2025-01-01", "2025-01-02", "2025-01-03"],
                    utc=True,
                ),
                "_record_source": ["batch"] * 3,
            }
        ),
        "orders": pd.DataFrame(
            {
                "order_id": ["O001", "O002", "O003"],
                "order_status": ["PLACED", "DELIVERED", "CANCELLED"],
                "updated_at": pd.to_datetime(
                    ["2025-01-01", "2025-01-02", "2025-01-03"],
                    utc=True,
                ),
            }
        ),
        "inventory": pd.DataFrame(
            {
                "inventory_id": ["I001", "I002", "I003"],
                "store_id": ["S001", "S001", "S002"],
                "product_id": ["P001", "P002", "P003"],
                "available_quantity": [10, 20, 30],
                "last_updated": pd.to_datetime(
                    ["2025-01-01", "2025-01-02", "2025-01-03"],
                    utc=True,
                ),
            }
        ),
        "payments": pd.DataFrame(
            {
                "payment_id": ["P001", "P002", "P003"],
                "payment_status": ["PENDING", "SUCCESS", "FAILED"],
                "transaction_reference": ["T001", "T002", "T003"],
                "amount": [100.0, 200.0, 300.0],
            }
        ),
    }

    for dataset, dataframe in datasets.items():
        relative_path = Path(dataset) / f"{dataset}.parquet"
        output_path = silver_root / relative_path
        output_path.parent.mkdir(parents=True, exist_ok=True)
        dataframe.to_parquet(output_path, index=False)

        records.append(
            {
                "dataset": dataset,
                "silver_file": str(relative_path),
            }
        )

    manifest_path = tmp_path / "silver_manifest.json"
    manifest_path.write_text(
        json.dumps({"version": 1, "records": records}),
        encoding="utf-8",
    )

    return manifest_path, silver_root


def test_generator_creates_twelve_events(
    silver_fixture: tuple[Path, Path],
    tmp_path: Path,
) -> None:
    manifest, silver_root = silver_fixture
    output = tmp_path / "events.jsonl"

    result = generate_cdc_events(manifest, silver_root, output)

    assert result["events_generated"] == 12
    assert result["operation_counts"] == {
        "INSERT": 4,
        "UPDATE": 4,
        "DELETE": 4,
    }
    assert output.is_file()
    assert len(output.read_text(encoding="utf-8").splitlines()) == 12


def test_events_can_be_deserialized(
    silver_fixture: tuple[Path, Path],
    tmp_path: Path,
) -> None:
    manifest, silver_root = silver_fixture
    output = tmp_path / "events.jsonl"

    generate_cdc_events(manifest, silver_root, output)

    events = [
        CDCEvent.from_json(line)
        for line in output.read_text(encoding="utf-8").splitlines()
    ]

    assert len(events) == 12


def test_each_dataset_has_all_three_operations(
    silver_fixture: tuple[Path, Path],
    tmp_path: Path,
) -> None:
    manifest, silver_root = silver_fixture
    output = tmp_path / "events.jsonl"

    generate_cdc_events(manifest, silver_root, output)

    events = [
        CDCEvent.from_json(line)
        for line in output.read_text(encoding="utf-8").splitlines()
    ]

    for dataset in ("customers", "orders", "inventory", "payments"):
        operations = {
            event.operation for event in events if event.entity_type == dataset
        }
        assert operations == {"INSERT", "UPDATE", "DELETE"}


def test_event_ids_are_unique(
    silver_fixture: tuple[Path, Path],
    tmp_path: Path,
) -> None:
    manifest, silver_root = silver_fixture
    output = tmp_path / "events.jsonl"

    generate_cdc_events(manifest, silver_root, output)

    events = [
        CDCEvent.from_json(line)
        for line in output.read_text(encoding="utf-8").splitlines()
    ]

    event_ids = [event.event_id for event in events]

    assert len(event_ids) == len(set(event_ids))


def test_generation_is_deterministic(
    silver_fixture: tuple[Path, Path],
    tmp_path: Path,
) -> None:
    manifest, silver_root = silver_fixture
    first = tmp_path / "first.jsonl"
    second = tmp_path / "second.jsonl"

    generate_cdc_events(manifest, silver_root, first, seed=42)
    generate_cdc_events(manifest, silver_root, second, seed=42)

    assert first.read_bytes() == second.read_bytes()


def test_original_silver_data_is_not_modified(
    silver_fixture: tuple[Path, Path],
    tmp_path: Path,
) -> None:
    manifest, silver_root = silver_fixture
    original = pd.read_parquet(silver_root / "customers" / "customers.parquet").copy(
        deep=True
    )

    generate_cdc_events(
        manifest,
        silver_root,
        tmp_path / "events.jsonl",
    )

    current = pd.read_parquet(silver_root / "customers" / "customers.parquet")

    pd.testing.assert_frame_equal(original, current)


def test_insert_update_delete_payload_shapes(
    silver_fixture: tuple[Path, Path],
    tmp_path: Path,
) -> None:
    manifest, silver_root = silver_fixture
    output = tmp_path / "events.jsonl"

    generate_cdc_events(manifest, silver_root, output)

    events = [
        CDCEvent.from_json(line)
        for line in output.read_text(encoding="utf-8").splitlines()
    ]

    for event in events:
        if event.operation == "INSERT":
            assert event.payload["before"] is None
            assert event.payload["after"] is not None
        elif event.operation == "UPDATE":
            assert event.payload["before"] is not None
            assert event.payload["after"] is not None
        else:
            assert event.payload["before"] is not None
            assert event.payload["after"] is None


def test_missing_manifest_is_rejected(tmp_path: Path) -> None:
    with pytest.raises(CDCGeneratorError):
        generate_cdc_events(
            tmp_path / "missing.json",
            tmp_path / "silver",
            tmp_path / "events.jsonl",
        )
