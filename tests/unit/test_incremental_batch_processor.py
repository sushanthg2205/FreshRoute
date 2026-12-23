"""Tests for the incremental Bronze batch processor."""

import json
from pathlib import Path

import pandas as pd
import pytest

from freshroute.incremental import batch_processor
from freshroute.incremental.batch_processor import (
    IncrementalBatchError,
    run_incremental_batch,
)
from freshroute.ingestion.batch_ingestor import calculate_sha256


def create_bronze_fixture(tmp_path: Path) -> dict[str, Path]:
    """Create a small checksum-validated Bronze dataset for testing."""
    bronze_root = tmp_path / "bronze"
    bronze_root.mkdir()

    source_path = bronze_root / "batch" / "customers" / "customers.parquet"
    source_path.parent.mkdir(parents=True)

    dataframe = pd.DataFrame(
        {
            "customer_id": ["C001", "C002", "C003"],
            "customer_name": ["Alice", "Bob", "Charlie"],
            "updated_at": [
                "2026-12-20T10:00:00+00:00",
                "2026-12-21T10:00:00+00:00",
                "2026-12-22T10:00:00+00:00",
            ],
            "_record_source": ["batch", "batch", "batch"],
        }
    )

    dataframe.to_parquet(source_path, index=False)

    bronze_manifest_path = tmp_path / "bronze_manifest.json"

    manifest = {
        "version": 1,
        "records": [
            {
                "dataset": "customers",
                "row_count": len(dataframe),
                "parquet_file": "batch/customers/customers.parquet",
                "parquet_sha256": calculate_sha256(source_path),
            }
        ],
    }

    bronze_manifest_path.write_text(
        json.dumps(manifest, indent=2),
        encoding="utf-8",
    )

    return {
        "bronze_root": bronze_root,
        "bronze_manifest": bronze_manifest_path,
        "output_root": tmp_path / "incremental",
        "output_manifest": tmp_path / "incremental_manifest.json",
        "watermark": tmp_path / "incremental_watermarks.json",
        "source": source_path,
    }


def run_fixture(paths: dict[str, Path]) -> dict:
    """Run the incremental processor using temporary fixture paths."""
    return run_incremental_batch(
        bronze_manifest_path=paths["bronze_manifest"],
        bronze_root=paths["bronze_root"],
        output_root=paths["output_root"],
        output_manifest_path=paths["output_manifest"],
        watermark_path=paths["watermark"],
    )


def test_first_run_processes_all_records(tmp_path):
    """The initial run should process every available customer."""
    paths = create_bronze_fixture(tmp_path)

    result = run_fixture(paths)

    assert result["datasets_found"] == 1
    assert result["processed"] == 1
    assert result["total_rows_selected"] == 3

    output = result["results"][0]
    assert output["status"] == "PROCESSED"
    assert output["rows"] == 3

    output_path = paths["output_root"] / output["parquet_file"]
    assert output_path.is_file()

    saved_data = pd.read_parquet(output_path)

    assert len(saved_data) == 3
    assert "_incremental_batch_id" in saved_data.columns
    assert "_incremental_processed_at_utc" in saved_data.columns

    assert paths["watermark"].is_file()


def test_second_run_is_idempotent(tmp_path):
    """A second run should not process records again."""
    paths = create_bronze_fixture(tmp_path)

    first_result = run_fixture(paths)
    second_result = run_fixture(paths)

    assert first_result["processed"] == 1
    assert second_result["processed"] == 0
    assert second_result["no_changes"] == 1
    assert second_result["total_rows_selected"] == 0


def test_failed_manifest_save_recovers_existing_output(tmp_path, monkeypatch):
    """A retry should recover output written before manifest persistence."""
    paths = create_bronze_fixture(tmp_path)

    original_save = batch_processor._save_json_atomic
    call_count = 0

    def fail_once(path, value):
        nonlocal call_count
        call_count += 1

        if call_count == 1:
            raise IncrementalBatchError("Simulated manifest write failure.")

        original_save(path, value)

    monkeypatch.setattr(
        batch_processor,
        "_save_json_atomic",
        fail_once,
    )

    with pytest.raises(
        IncrementalBatchError,
        match="Simulated manifest write failure",
    ):
        run_fixture(paths)

    # The Parquet output exists, but the watermark must not be committed.
    assert not paths["watermark"].exists()

    output_files = list(
        (paths["output_root"] / "processed" / "customers").glob("*.parquet")
    )
    assert len(output_files) == 1

    # Restore normal manifest persistence and retry.
    monkeypatch.setattr(
        batch_processor,
        "_save_json_atomic",
        original_save,
    )

    result = run_fixture(paths)

    assert result["recovered"] == 1
    assert result["processed"] == 0
    assert result["total_rows_selected"] == 3
    assert paths["watermark"].is_file()


def test_bronze_checksum_mismatch_is_rejected(tmp_path):
    """Modified Bronze data must not be processed."""
    paths = create_bronze_fixture(tmp_path)

    dataframe = pd.read_parquet(paths["source"])
    dataframe.loc[0, "customer_name"] = "Modified"
    dataframe.to_parquet(paths["source"], index=False)

    with pytest.raises(
        IncrementalBatchError,
        match="checksum mismatch",
    ):
        run_fixture(paths)


def test_bronze_row_count_mismatch_is_rejected(tmp_path):
    """Incorrect manifest row counts must be rejected."""
    paths = create_bronze_fixture(tmp_path)

    manifest = json.loads(paths["bronze_manifest"].read_text(encoding="utf-8"))
    manifest["records"][0]["row_count"] = 999

    paths["bronze_manifest"].write_text(
        json.dumps(manifest),
        encoding="utf-8",
    )

    with pytest.raises(
        IncrementalBatchError,
        match="row count mismatch",
    ):
        run_fixture(paths)


def test_unsafe_bronze_path_is_rejected(tmp_path):
    """Parent-directory traversal in manifest paths must be rejected."""
    paths = create_bronze_fixture(tmp_path)

    manifest = json.loads(paths["bronze_manifest"].read_text(encoding="utf-8"))
    manifest["records"][0]["parquet_file"] = "../outside.parquet"

    paths["bronze_manifest"].write_text(
        json.dumps(manifest),
        encoding="utf-8",
    )

    with pytest.raises(
        IncrementalBatchError,
        match="unsafe path",
    ):
        run_fixture(paths)


def test_missing_timestamp_column_is_rejected(tmp_path):
    """Datasets without the configured timestamp must fail safely."""
    paths = create_bronze_fixture(tmp_path)

    dataframe = pd.read_parquet(paths["source"])
    dataframe = dataframe.drop(columns=["updated_at"])
    dataframe.to_parquet(paths["source"], index=False)

    manifest = json.loads(paths["bronze_manifest"].read_text(encoding="utf-8"))
    manifest["records"][0]["parquet_sha256"] = calculate_sha256(paths["source"])

    paths["bronze_manifest"].write_text(
        json.dumps(manifest),
        encoding="utf-8",
    )

    with pytest.raises(
        ValueError,
        match="missing timestamp column",
    ):
        run_fixture(paths)


def append_new_customer(paths: dict[str, Path]) -> None:
    """Add one later customer and refresh the Bronze manifest."""
    dataframe = pd.read_parquet(paths["source"])

    new_customer = pd.DataFrame(
        {
            "customer_id": ["C004"],
            "customer_name": ["Diana"],
            "updated_at": ["2026-12-23T10:00:00+00:00"],
            "_record_source": ["batch"],
        }
    )

    updated_dataframe = pd.concat(
        [dataframe, new_customer],
        ignore_index=True,
    )
    updated_dataframe.to_parquet(paths["source"], index=False)

    manifest = json.loads(paths["bronze_manifest"].read_text(encoding="utf-8"))
    manifest["records"][0]["row_count"] = len(updated_dataframe)
    manifest["records"][0]["parquet_sha256"] = calculate_sha256(paths["source"])

    paths["bronze_manifest"].write_text(
        json.dumps(manifest, indent=2),
        encoding="utf-8",
    )


def test_new_customer_is_processed_incrementally(tmp_path):
    """Only a customer newer than the watermark should be processed."""
    paths = create_bronze_fixture(tmp_path)

    first_result = run_fixture(paths)
    assert first_result["processed"] == 1
    assert first_result["total_rows_selected"] == 3

    append_new_customer(paths)

    second_result = run_fixture(paths)

    assert second_result["processed"] == 1
    assert second_result["total_rows_selected"] == 1

    output = second_result["results"][0]
    assert output["status"] == "PROCESSED"
    assert output["rows"] == 1

    output_path = paths["output_root"] / output["parquet_file"]
    saved_data = pd.read_parquet(output_path)

    assert len(saved_data) == 1
    assert saved_data["customer_id"].tolist() == ["C004"]


def test_failed_incremental_processing_does_not_advance_watermark(
    tmp_path,
    monkeypatch,
):
    """A processing failure must leave the previous watermark unchanged."""
    paths = create_bronze_fixture(tmp_path)

    first_result = run_fixture(paths)
    assert first_result["processed"] == 1

    original_watermark = json.loads(paths["watermark"].read_text(encoding="utf-8"))
    append_new_customer(paths)

    original_writer = batch_processor._write_incremental_output

    def fail_processing(*args, **kwargs):
        raise IncrementalBatchError("Simulated incremental processing failure.")

    monkeypatch.setattr(
        batch_processor,
        "_write_incremental_output",
        fail_processing,
    )

    with pytest.raises(
        IncrementalBatchError,
        match="Simulated incremental processing failure",
    ):
        run_fixture(paths)

    current_watermark = json.loads(paths["watermark"].read_text(encoding="utf-8"))

    assert current_watermark == original_watermark

    monkeypatch.setattr(
        batch_processor,
        "_write_incremental_output",
        original_writer,
    )

    retry_result = run_fixture(paths)

    assert retry_result["processed"] == 1
    assert retry_result["total_rows_selected"] == 1


def test_new_customer_is_not_processed_twice(tmp_path):
    """After processing a new customer, a rerun should select no records."""
    paths = create_bronze_fixture(tmp_path)

    run_fixture(paths)
    append_new_customer(paths)

    first_incremental_result = run_fixture(paths)
    second_incremental_result = run_fixture(paths)

    assert first_incremental_result["processed"] == 1
    assert first_incremental_result["total_rows_selected"] == 1

    assert second_incremental_result["processed"] == 0
    assert second_incremental_result["no_changes"] == 1
    assert second_incremental_result["total_rows_selected"] == 0
