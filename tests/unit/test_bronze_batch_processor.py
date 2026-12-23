import hashlib
import json
from pathlib import Path

import pyarrow as pa
import pyarrow.csv as pacsv
import pyarrow.parquet as pq
import pytest

from freshroute.bronze.batch_processor import (
    BronzeBatchError,
    process_bronze_batch,
)


def _sha256(path: Path) -> str:
    digest = hashlib.sha256()

    with path.open("rb") as file:
        for chunk in iter(lambda: file.read(1024 * 1024), b""):
            digest.update(chunk)

    return digest.hexdigest()


def _create_batch_fixture(
    tmp_path: Path,
) -> tuple[Path, Path, Path, Path]:
    bronze_root = tmp_path / "bronze"
    source_dir = bronze_root / "batch" / "customers"
    source_dir.mkdir(parents=True)

    source_file = source_dir / "customers.csv"

    table = pa.table(
        {
            "customer_id": ["C001", "C002"],
            "customer_name": ["Alice", "Bob"],
        }
    )

    pacsv.write_csv(table, source_file)

    source_hash = _sha256(source_file)

    batch_manifest = tmp_path / "batch_manifest.json"

    manifest_data = {
        "version": 1,
        "ingestions": [
            {
                "run_id": "test-run-001",
                "dataset": "customers",
                "source_file": "customers.csv",
                "sha256": source_hash,
                "row_count": 2,
                "column_count": 2,
                "columns": [
                    "customer_id",
                    "customer_name",
                ],
                "bronze_file": "batch/customers/customers.csv",
                "ingested_at_utc": "2026-01-01T00:00:00+00:00",
            }
        ],
    }

    batch_manifest.write_text(
        json.dumps(manifest_data, indent=2),
        encoding="utf-8",
    )

    output_root = bronze_root / "parquet"
    output_manifest = tmp_path / "bronze_manifest.json"

    return (
        bronze_root,
        batch_manifest,
        output_root,
        output_manifest,
    )


def test_batch_processor_creates_enriched_parquet(
    tmp_path: Path,
) -> None:
    (
        bronze_root,
        batch_manifest,
        output_root,
        output_manifest,
    ) = _create_batch_fixture(tmp_path)

    result = process_bronze_batch(
        batch_manifest_path=batch_manifest,
        bronze_root=bronze_root,
        output_root=output_root,
        output_manifest_path=output_manifest,
    )

    assert result["processed"] == 1
    assert result["skipped"] == 0
    assert result["total_rows"] == 2

    source_file = bronze_root / "batch" / "customers" / "customers.csv"
    source_hash = _sha256(source_file)[:16]

    parquet_file = (
        output_root / "batch" / "customers" / f"customers_{source_hash}.parquet"
    )

    assert parquet_file.is_file()

    parquet_table = pq.read_table(parquet_file)

    assert parquet_table.num_rows == 2

    required_metadata = {
        "_source_file",
        "_source_sha256",
        "_ingestion_run_id",
        "_ingested_at_utc",
        "_record_source",
    }

    assert required_metadata.issubset(set(parquet_table.column_names))

    assert set(parquet_table["_record_source"].to_pylist()) == {"batch"}

    assert set(parquet_table["_source_sha256"].to_pylist()) == {_sha256(source_file)}

    saved_manifest = json.loads(output_manifest.read_text(encoding="utf-8"))

    assert len(saved_manifest["records"]) == 1
    assert saved_manifest["records"][0]["row_count"] == 2


def test_batch_processor_is_idempotent(
    tmp_path: Path,
) -> None:
    (
        bronze_root,
        batch_manifest,
        output_root,
        output_manifest,
    ) = _create_batch_fixture(tmp_path)

    first_result = process_bronze_batch(
        batch_manifest_path=batch_manifest,
        bronze_root=bronze_root,
        output_root=output_root,
        output_manifest_path=output_manifest,
    )

    second_result = process_bronze_batch(
        batch_manifest_path=batch_manifest,
        bronze_root=bronze_root,
        output_root=output_root,
        output_manifest_path=output_manifest,
    )

    assert first_result["processed"] == 1
    assert first_result["skipped"] == 0

    assert second_result["processed"] == 0
    assert second_result["skipped"] == 1


def test_batch_processor_rejects_source_checksum_mismatch(
    tmp_path: Path,
) -> None:
    (
        bronze_root,
        batch_manifest,
        output_root,
        output_manifest,
    ) = _create_batch_fixture(tmp_path)

    manifest_data = json.loads(batch_manifest.read_text(encoding="utf-8"))

    manifest_data["ingestions"][0]["sha256"] = "invalid-checksum"

    batch_manifest.write_text(
        json.dumps(manifest_data),
        encoding="utf-8",
    )

    with pytest.raises(BronzeBatchError):
        process_bronze_batch(
            batch_manifest_path=batch_manifest,
            bronze_root=bronze_root,
            output_root=output_root,
            output_manifest_path=output_manifest,
        )


def test_batch_processor_rejects_missing_source_file(
    tmp_path: Path,
) -> None:
    (
        bronze_root,
        batch_manifest,
        output_root,
        output_manifest,
    ) = _create_batch_fixture(tmp_path)

    source_file = bronze_root / "batch" / "customers" / "customers.csv"
    source_file.unlink()

    with pytest.raises(BronzeBatchError):
        process_bronze_batch(
            batch_manifest_path=batch_manifest,
            bronze_root=bronze_root,
            output_root=output_root,
            output_manifest_path=output_manifest,
        )


def test_batch_processor_rejects_missing_manifest(
    tmp_path: Path,
) -> None:
    bronze_root = tmp_path / "bronze"
    bronze_root.mkdir()

    with pytest.raises(BronzeBatchError):
        process_bronze_batch(
            batch_manifest_path=tmp_path / "missing_manifest.json",
            bronze_root=bronze_root,
            output_root=bronze_root / "parquet",
            output_manifest_path=tmp_path / "output_manifest.json",
        )
