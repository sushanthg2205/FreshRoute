import json
from pathlib import Path

import pytest

from freshroute.ingestion.batch_ingestor import (
    BatchIngestionError,
    ingest_batch,
    inspect_csv,
)


def create_csv(path: Path, content: str) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(content, encoding="utf-8")


def test_batch_ingestion_copies_source_files(tmp_path):
    raw_dir = tmp_path / "raw"
    bronze_dir = tmp_path / "bronze"
    manifest_path = tmp_path / "checkpoints" / "manifest.json"

    create_csv(
        raw_dir / "customers.csv",
        "customer_id,name\nC001,Asha\nC002,Ravi\n",
    )
    create_csv(
        raw_dir / "orders.csv",
        "order_id,customer_id\nO001,C001\n",
    )

    result = ingest_batch(raw_dir, bronze_dir, manifest_path)

    assert result["datasets_found"] == 2
    assert result["ingested"] == 2
    assert result["skipped"] == 0
    assert result["total_rows"] == 3

    assert len(list(bronze_dir.glob("batch/*/*.csv"))) == 2
    assert manifest_path.exists()


def test_second_run_skips_unchanged_files(tmp_path):
    raw_dir = tmp_path / "raw"
    bronze_dir = tmp_path / "bronze"
    manifest_path = tmp_path / "manifest.json"

    create_csv(raw_dir / "customers.csv", "id,name\n1,Asha\n")

    first = ingest_batch(raw_dir, bronze_dir, manifest_path)
    second = ingest_batch(raw_dir, bronze_dir, manifest_path)

    assert first["ingested"] == 1
    assert second["ingested"] == 0
    assert second["skipped"] == 1
    assert len(list(bronze_dir.glob("batch/*/*.csv"))) == 1


def test_changed_source_content_creates_new_version(tmp_path):
    raw_dir = tmp_path / "raw"
    bronze_dir = tmp_path / "bronze"
    manifest_path = tmp_path / "manifest.json"

    source = raw_dir / "customers.csv"
    create_csv(source, "id,name\n1,Asha\n")

    first = ingest_batch(raw_dir, bronze_dir, manifest_path)

    create_csv(source, "id,name\n1,Asha\n2,Ravi\n")

    second = ingest_batch(raw_dir, bronze_dir, manifest_path)

    assert first["ingested"] == 1
    assert second["ingested"] == 1
    assert second["total_rows"] == 2
    assert len(list(bronze_dir.glob("batch/*/*.csv"))) == 2

    manifest = json.loads(manifest_path.read_text(encoding="utf-8"))
    assert len(manifest["ingestions"]) == 2


def test_invalid_csv_column_count_is_rejected(tmp_path):
    source = tmp_path / "broken.csv"
    create_csv(source, "id,name\n1,Asha,Unexpected\n")

    with pytest.raises(BatchIngestionError, match="invalid column count"):
        inspect_csv(source)


def test_empty_csv_is_rejected(tmp_path):
    source = tmp_path / "empty.csv"
    create_csv(source, "")

    with pytest.raises(BatchIngestionError, match="empty"):
        inspect_csv(source)


def test_missing_raw_directory_is_rejected(tmp_path):
    with pytest.raises(BatchIngestionError, match="does not exist"):
        ingest_batch(
            tmp_path / "missing",
            tmp_path / "bronze",
            tmp_path / "manifest.json",
        )


def test_corrupted_manifest_is_rejected(tmp_path):
    raw_dir = tmp_path / "raw"
    create_csv(raw_dir / "customers.csv", "id,name\n1,Asha\n")

    manifest_path = tmp_path / "manifest.json"
    manifest_path.write_text("{invalid-json", encoding="utf-8")

    with pytest.raises(BatchIngestionError, match="Unable to read"):
        ingest_batch(
            raw_dir,
            tmp_path / "bronze",
            manifest_path,
        )
