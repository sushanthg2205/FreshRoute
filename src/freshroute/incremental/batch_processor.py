"""Run checksum-validated, idempotent incremental processing on Bronze data."""

import hashlib
import json
import tempfile
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

import pandas as pd

from freshroute.incremental.processing_coordinator import (
    IncrementalProcessingCoordinator,
)
from freshroute.incremental.watermark_manager import WatermarkManager
from freshroute.ingestion.batch_ingestor import calculate_sha256


class IncrementalBatchError(Exception):
    """Raised when incremental batch processing cannot complete safely."""


def _load_json(path: Path, label: str) -> dict[str, Any]:
    """Load and validate a JSON object."""
    try:
        value = json.loads(path.read_text(encoding="utf-8"))
    except (OSError, json.JSONDecodeError) as exc:
        raise IncrementalBatchError(f"Unable to read {label}: {exc}") from exc

    if not isinstance(value, dict):
        raise IncrementalBatchError(f"{label} must contain a JSON object.")

    return value


def _save_json_atomic(path: Path, value: dict[str, Any]) -> None:
    """Write JSON atomically."""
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
    except OSError as exc:
        raise IncrementalBatchError(
            f"Unable to save incremental manifest: {exc}"
        ) from exc
    finally:
        if temporary_path and temporary_path.exists():
            temporary_path.unlink()


def _write_parquet_atomic(dataframe: pd.DataFrame, destination: Path) -> None:
    """Write a Parquet file using a temporary file and atomic replacement."""
    destination.parent.mkdir(parents=True, exist_ok=True)
    temporary_path = None

    try:
        with tempfile.NamedTemporaryFile(
            dir=destination.parent,
            prefix=".incremental_",
            suffix=".parquet.tmp",
            delete=False,
        ) as file:
            temporary_path = Path(file.name)

        dataframe.to_parquet(
            temporary_path,
            index=False,
            engine="pyarrow",
            compression="snappy",
        )
        temporary_path.replace(destination)
    except (OSError, ValueError) as exc:
        raise IncrementalBatchError(
            f"Unable to write incremental Parquet file: {exc}"
        ) from exc
    finally:
        if temporary_path and temporary_path.exists():
            temporary_path.unlink()


def _dataframe_fingerprint(dataframe: pd.DataFrame) -> str:
    """Calculate a deterministic fingerprint for selected source records."""
    try:
        row_hashes = pd.util.hash_pandas_object(
            dataframe,
            index=False,
            categorize=True,
        )
    except (TypeError, ValueError) as exc:
        raise IncrementalBatchError(
            f"Unable to fingerprint incremental records: {exc}"
        ) from exc

    digest = hashlib.sha256()
    digest.update(
        json.dumps(list(dataframe.columns), separators=(",", ":")).encode("utf-8")
    )
    digest.update(row_hashes.to_numpy().tobytes())
    return digest.hexdigest()


def _validate_relative_path(value: Any, label: str) -> Path:
    """Reject absolute paths and parent-directory traversal."""
    if not isinstance(value, str) or not value.strip():
        raise IncrementalBatchError(f"{label} must be a non-empty path.")

    path = Path(value)

    if path.is_absolute() or ".." in path.parts:
        raise IncrementalBatchError(f"{label} contains an unsafe path.")

    return path


def _load_incremental_manifest(path: Path) -> dict[str, Any]:
    """Load an existing incremental output manifest."""
    if not path.exists():
        return {"version": 1, "records": []}

    manifest = _load_json(path, "incremental output manifest")

    if manifest.get("version") != 1 or not isinstance(manifest.get("records"), list):
        raise IncrementalBatchError(
            "Incremental output manifest has an invalid structure."
        )

    return manifest


def _write_incremental_output(
    dataset: str,
    records: pd.DataFrame,
    output_root: Path,
    manifest: dict[str, Any],
) -> dict[str, Any]:
    """Persist one deterministic incremental batch and update its manifest."""
    fingerprint = _dataframe_fingerprint(records)
    batch_id = fingerprint[:24]

    relative_output = Path("processed") / dataset / f"{dataset}_{batch_id}.parquet"
    destination = output_root / relative_output

    existing_entry = next(
        (
            entry
            for entry in manifest["records"]
            if isinstance(entry, dict)
            and entry.get("dataset") == dataset
            and entry.get("batch_id") == batch_id
        ),
        None,
    )

    if destination.exists():
        try:
            existing_data = pd.read_parquet(destination)
        except (OSError, ValueError) as exc:
            raise IncrementalBatchError(
                f"Unable to verify existing output: {destination}"
            ) from exc

        metadata_columns = [
            "_incremental_batch_id",
            "_incremental_processed_at_utc",
        ]
        source_columns = list(records.columns)

        if not set(source_columns).issubset(existing_data.columns):
            raise IncrementalBatchError(
                f"Existing output is missing source columns: {destination}"
            )

        existing_source = existing_data[source_columns]

        if (
            len(existing_source) != len(records)
            or _dataframe_fingerprint(existing_source) != fingerprint
        ):
            raise IncrementalBatchError(
                f"Existing output does not match the expected batch: {destination}"
            )

        if not set(metadata_columns).issubset(existing_data.columns):
            raise IncrementalBatchError(
                f"Existing output is missing incremental metadata: {destination}"
            )

        status = "RECOVERED" if existing_entry is None else "SKIPPED"

    else:
        if existing_entry is not None:
            raise IncrementalBatchError(
                f"Manifest references a missing output: {destination}"
            )

        output = records.copy()
        output["_incremental_batch_id"] = batch_id
        output["_incremental_processed_at_utc"] = datetime.now(UTC).isoformat()

        _write_parquet_atomic(output, destination)
        status = "PROCESSED"

    output_checksum = calculate_sha256(destination)

    if existing_entry is not None:
        if existing_entry.get("output_sha256") != output_checksum:
            raise IncrementalBatchError(
                f"Existing output checksum mismatch: {destination}"
            )
    else:
        manifest["records"].append(
            {
                "dataset": dataset,
                "batch_id": batch_id,
                "row_count": len(records),
                "column_count": len(records.columns) + 2,
                "source_columns": list(records.columns),
                "parquet_file": relative_output.as_posix(),
                "output_sha256": output_checksum,
                "processed_at_utc": datetime.now(UTC).isoformat(),
            }
        )

    return {
        "dataset": dataset,
        "batch_id": batch_id,
        "rows": len(records),
        "status": status,
        "parquet_file": relative_output.as_posix(),
    }


def run_incremental_batch(
    bronze_manifest_path: Path,
    bronze_root: Path,
    output_root: Path,
    output_manifest_path: Path,
    watermark_path: Path,
) -> dict[str, Any]:
    """Process Bronze datasets incrementally with independent watermarks.

    Bronze inputs are never modified. Each dataset is processed and
    checkpointed independently. A failed dataset can be retried safely.
    """
    bronze_manifest_path = Path(bronze_manifest_path)
    bronze_root = Path(bronze_root)
    output_root = Path(output_root)
    output_manifest_path = Path(output_manifest_path)
    watermark_path = Path(watermark_path)

    if not bronze_manifest_path.is_file():
        raise IncrementalBatchError(
            f"Bronze manifest not found: {bronze_manifest_path}"
        )

    bronze_manifest = _load_json(
        bronze_manifest_path,
        "Bronze batch manifest",
    )

    if (
        bronze_manifest.get("version") != 1
        or not isinstance(bronze_manifest.get("records"), list)
        or not bronze_manifest["records"]
    ):
        raise IncrementalBatchError("Bronze batch manifest has an invalid structure.")

    output_manifest = _load_incremental_manifest(output_manifest_path)
    watermark_manager = WatermarkManager(watermark_path)
    coordinator = IncrementalProcessingCoordinator(watermark_manager)

    seen_datasets = set()
    results = []

    for source_entry in bronze_manifest["records"]:
        if not isinstance(source_entry, dict):
            raise IncrementalBatchError("Bronze manifest contains an invalid record.")

        dataset = source_entry.get("dataset")
        if not isinstance(dataset, str) or not dataset.strip():
            raise IncrementalBatchError(
                "Bronze manifest contains an invalid dataset name."
            )

        dataset = dataset.strip()

        if dataset in seen_datasets:
            raise IncrementalBatchError(
                f"Duplicate dataset in Bronze manifest: {dataset}"
            )
        seen_datasets.add(dataset)

        required_fields = {
            "row_count",
            "parquet_file",
            "parquet_sha256",
        }
        if not required_fields.issubset(source_entry):
            raise IncrementalBatchError(
                f"Bronze manifest entry is incomplete: {dataset}"
            )

        relative_source = _validate_relative_path(
            source_entry["parquet_file"],
            f"{dataset} Parquet path",
        )
        source_path = bronze_root / relative_source

        if not source_path.is_file():
            raise IncrementalBatchError(f"Bronze Parquet file not found: {source_path}")

        expected_checksum = source_entry["parquet_sha256"]
        if not isinstance(expected_checksum, str) or len(expected_checksum) != 64:
            raise IncrementalBatchError(
                f"Invalid Bronze checksum for dataset: {dataset}"
            )

        if calculate_sha256(source_path) != expected_checksum:
            raise IncrementalBatchError(
                f"Bronze checksum mismatch for dataset: {dataset}"
            )

        try:
            dataframe = pd.read_parquet(source_path)
        except (OSError, ValueError) as exc:
            raise IncrementalBatchError(
                f"Unable to read Bronze dataset '{dataset}': {exc}"
            ) from exc

        if len(dataframe) != source_entry["row_count"]:
            raise IncrementalBatchError(
                f"Bronze row count mismatch for dataset: {dataset}"
            )

        def processor(
            records: pd.DataFrame,
            current_dataset: str = dataset,
        ) -> dict[str, Any]:
            result = _write_incremental_output(
                dataset=current_dataset,
                records=records,
                output_root=output_root,
                manifest=output_manifest,
            )
            _save_json_atomic(output_manifest_path, output_manifest)
            return result

        processing_result = coordinator.process(
            dataset=dataset,
            dataframe=dataframe,
            processor=processor,
        )

        if processing_result.processed:
            results.append(processing_result.processor_result)
        else:
            results.append(
                {
                    "dataset": dataset,
                    "rows": 0,
                    "status": "NO_CHANGES",
                    "parquet_file": None,
                }
            )

    return {
        "datasets_found": len(results),
        "processed": sum(item["status"] == "PROCESSED" for item in results),
        "recovered": sum(item["status"] == "RECOVERED" for item in results),
        "skipped": sum(item["status"] == "SKIPPED" for item in results),
        "no_changes": sum(item["status"] == "NO_CHANGES" for item in results),
        "total_rows_selected": sum(item["rows"] for item in results),
        "results": results,
        "watermarks": {
            dataset: timestamp.isoformat()
            for dataset, timestamp in watermark_manager.get_all().items()
        },
    }
