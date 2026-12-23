"""Convert immutable batch CSV files into metadata-enriched Bronze Parquet."""

import json
import tempfile
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

import pyarrow as pa
import pyarrow.csv as pacsv
import pyarrow.parquet as pq

from freshroute.ingestion.batch_ingestor import calculate_sha256


class BronzeBatchError(Exception):
    """Raised when Bronze batch processing cannot complete safely."""


def _load_json(path: Path, label: str) -> dict[str, Any]:
    try:
        value = json.loads(path.read_text(encoding="utf-8"))
    except (OSError, json.JSONDecodeError) as exc:
        raise BronzeBatchError(f"Unable to read {label}: {exc}") from exc

    if not isinstance(value, dict):
        raise BronzeBatchError(f"{label} must contain a JSON object.")

    return value


def _save_json_atomic(path: Path, value: dict[str, Any]) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    temporary_path = None

    try:
        with tempfile.NamedTemporaryFile(
            mode="w",
            encoding="utf-8",
            newline="\n",
            dir=path.parent,
            suffix=".tmp",
            delete=False,
        ) as file:
            json.dump(value, file, indent=2)
            file.write("\n")
            temporary_path = Path(file.name)

        temporary_path.replace(path)
    finally:
        if temporary_path and temporary_path.exists():
            temporary_path.unlink()


def _write_parquet_atomic(table: pa.Table, destination: Path) -> None:
    destination.parent.mkdir(parents=True, exist_ok=True)
    temporary_path = None

    try:
        with tempfile.NamedTemporaryFile(
            dir=destination.parent,
            prefix=".bronze_",
            suffix=".parquet.tmp",
            delete=False,
        ) as file:
            temporary_path = Path(file.name)

        pq.write_table(table, temporary_path, compression="snappy")
        temporary_path.replace(destination)
    finally:
        if temporary_path and temporary_path.exists():
            temporary_path.unlink()


def process_bronze_batch(
    batch_manifest_path: Path,
    bronze_root: Path,
    output_root: Path,
    output_manifest_path: Path,
) -> dict[str, Any]:
    """Convert batch-ingested CSV files to enriched Parquet files."""
    batch_manifest_path = Path(batch_manifest_path)
    bronze_root = Path(bronze_root)
    output_root = Path(output_root)
    output_manifest_path = Path(output_manifest_path)

    if not batch_manifest_path.is_file():
        raise BronzeBatchError(
            f"Batch ingestion manifest not found: {batch_manifest_path}"
        )

    batch_manifest = _load_json(batch_manifest_path, "batch ingestion manifest")

    if (
        batch_manifest.get("version") != 1
        or not isinstance(batch_manifest.get("ingestions"), list)
        or not batch_manifest["ingestions"]
    ):
        raise BronzeBatchError("Batch ingestion manifest has an invalid structure.")

    if output_manifest_path.exists():
        output_manifest = _load_json(
            output_manifest_path,
            "Bronze batch manifest",
        )
        if output_manifest.get("version") != 1 or not isinstance(
            output_manifest.get("records"), list
        ):
            raise BronzeBatchError("Bronze batch manifest has an invalid structure.")
    else:
        output_manifest = {"version": 1, "records": []}

    existing = {
        (item.get("dataset"), item.get("source_sha256")): item
        for item in output_manifest["records"]
        if isinstance(item, dict)
    }

    run_id = datetime.now(UTC).strftime("%Y%m%dT%H%M%S%fZ")
    results = []

    for source_entry in batch_manifest["ingestions"]:
        if not isinstance(source_entry, dict):
            raise BronzeBatchError("Batch manifest contains an invalid entry.")

        required = {
            "dataset",
            "source_file",
            "sha256",
            "row_count",
            "bronze_file",
            "run_id",
            "ingested_at_utc",
        }
        if not required.issubset(source_entry):
            raise BronzeBatchError("Batch manifest entry is missing required fields.")

        dataset = source_entry["dataset"]
        checksum = source_entry["sha256"]
        relative_source = Path(source_entry["bronze_file"])

        if (
            not isinstance(dataset, str)
            or not dataset
            or not isinstance(checksum, str)
            or len(checksum) != 64
            or relative_source.is_absolute()
            or ".." in relative_source.parts
        ):
            raise BronzeBatchError("Batch manifest contains unsafe file metadata.")

        source_path = bronze_root / relative_source

        if not source_path.is_file():
            raise BronzeBatchError(f"Bronze CSV file not found: {source_path}")

        actual_checksum = calculate_sha256(source_path)
        if actual_checksum != checksum:
            raise BronzeBatchError(f"Source checksum mismatch for dataset '{dataset}'.")

        destination_relative = (
            Path("batch") / dataset / f"{dataset}_{checksum[:16]}.parquet"
        )
        destination = output_root / destination_relative
        manifest_key = (dataset, checksum)
        previous_entry = existing.get(manifest_key)

        if previous_entry:
            if not destination.is_file():
                raise BronzeBatchError(
                    f"Previously processed Parquet file is missing: {destination}"
                )

            if calculate_sha256(destination) != previous_entry.get("parquet_sha256"):
                raise BronzeBatchError(
                    f"Existing Parquet file checksum mismatch: {destination}"
                )

            results.append(
                {
                    "dataset": dataset,
                    "rows": previous_entry["row_count"],
                    "status": "SKIPPED",
                    "parquet_file": str(destination),
                }
            )
            continue

        if destination.exists():
            raise BronzeBatchError(
                f"Untracked Parquet output already exists: {destination}"
            )

        try:
            table = pacsv.read_csv(source_path)
        except (pa.ArrowException, OSError) as exc:
            raise BronzeBatchError(
                f"Unable to read CSV dataset '{dataset}': {exc}"
            ) from exc

        if table.num_rows != source_entry["row_count"]:
            raise BronzeBatchError(
                f"Row count mismatch for '{dataset}': "
                f"expected {source_entry['row_count']}, found {table.num_rows}."
            )

        metadata = {
            "_source_file": source_entry["source_file"],
            "_source_sha256": checksum,
            "_ingestion_run_id": source_entry["run_id"],
            "_ingested_at_utc": source_entry["ingested_at_utc"],
            "_record_source": "batch",
        }

        for column, value in metadata.items():
            table = table.append_column(
                column,
                pa.array([value] * table.num_rows, type=pa.string()),
            )

        _write_parquet_atomic(table, destination)
        parquet_checksum = calculate_sha256(destination)

        entry = {
            "run_id": run_id,
            "dataset": dataset,
            "source_file": source_entry["source_file"],
            "source_sha256": checksum,
            "row_count": table.num_rows,
            "column_count": table.num_columns,
            "business_columns": [
                column for column in table.column_names if not column.startswith("_")
            ],
            "metadata_columns": list(metadata),
            "parquet_file": destination_relative.as_posix(),
            "parquet_sha256": parquet_checksum,
            "processed_at_utc": datetime.now(UTC).isoformat(),
        }

        output_manifest["records"].append(entry)
        existing[manifest_key] = entry

        results.append(
            {
                "dataset": dataset,
                "rows": table.num_rows,
                "status": "PROCESSED",
                "parquet_file": str(destination),
            }
        )

    _save_json_atomic(output_manifest_path, output_manifest)

    return {
        "run_id": run_id,
        "datasets_found": len(results),
        "processed": sum(item["status"] == "PROCESSED" for item in results),
        "skipped": sum(item["status"] == "SKIPPED" for item in results),
        "total_rows": sum(item["rows"] for item in results),
        "results": results,
    }
