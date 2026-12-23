"""Persist validated Bronze batch datasets into the FreshRoute Silver layer."""

import json
import tempfile
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

import pandas as pd

from freshroute.ingestion.batch_ingestor import calculate_sha256
from freshroute.silver.relationship_validator import validate_relationships
from freshroute.silver.transformer import clean_and_validate_frame


class SilverBatchError(Exception):
    """Raised when Silver batch processing cannot complete safely."""


def _load_json(path: Path, label: str) -> dict[str, Any]:
    try:
        value = json.loads(path.read_text(encoding="utf-8"))
    except (OSError, json.JSONDecodeError) as exc:
        raise SilverBatchError(f"Unable to read {label}: {exc}") from exc

    if not isinstance(value, dict):
        raise SilverBatchError(f"{label} must contain a JSON object.")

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


def _write_parquet_atomic(frame: pd.DataFrame, destination: Path) -> None:
    destination.parent.mkdir(parents=True, exist_ok=True)
    temporary_path = None

    try:
        with tempfile.NamedTemporaryFile(
            dir=destination.parent,
            prefix=".silver_",
            suffix=".parquet.tmp",
            delete=False,
        ) as file:
            temporary_path = Path(file.name)

        frame.to_parquet(
            temporary_path,
            index=False,
            engine="pyarrow",
            compression="snappy",
        )
        temporary_path.replace(destination)
    finally:
        if temporary_path and temporary_path.exists():
            temporary_path.unlink()


def _safe_relative_path(value: Any, label: str) -> Path:
    if not isinstance(value, str) or not value:
        raise SilverBatchError(f"{label} must be a non-empty relative path.")

    path = Path(value)

    if path.is_absolute() or ".." in path.parts:
        raise SilverBatchError(f"{label} contains an unsafe path.")

    return path


def _combine_quarantine(
    initial: pd.DataFrame,
    relationship: pd.DataFrame,
) -> pd.DataFrame:
    frames = [frame for frame in (initial, relationship) if not frame.empty]

    if not frames:
        return pd.DataFrame()

    return pd.concat(frames, ignore_index=True)


def _verify_existing_output(
    entry: dict[str, Any],
    silver_root: Path,
    quarantine_root: Path,
    source_checksum: str,
) -> None:
    """Verify previously recorded outputs before treating a run as skipped."""
    if entry.get("source_sha256") != source_checksum:
        raise SilverBatchError("Existing Silver manifest source checksum mismatch.")

    silver_relative = _safe_relative_path(
        entry.get("silver_file"),
        "Silver output path",
    )
    silver_path = silver_root / silver_relative

    if not silver_path.is_file():
        raise SilverBatchError(
            f"Previously processed Silver file is missing: {silver_path}"
        )

    if calculate_sha256(silver_path) != entry.get("silver_sha256"):
        raise SilverBatchError(f"Silver output checksum mismatch: {silver_path}")

    quarantine_relative = entry.get("quarantine_file")

    if quarantine_relative is not None:
        quarantine_relative = _safe_relative_path(
            quarantine_relative,
            "Quarantine output path",
        )
        quarantine_path = quarantine_root / quarantine_relative

        if not quarantine_path.is_file():
            raise SilverBatchError(
                f"Previously processed quarantine file is missing: {quarantine_path}"
            )

        if calculate_sha256(quarantine_path) != entry.get("quarantine_sha256"):
            raise SilverBatchError(
                f"Quarantine output checksum mismatch: {quarantine_path}"
            )


def process_silver_batch(
    bronze_manifest_path: Path,
    bronze_root: Path,
    silver_root: Path,
    quarantine_root: Path,
    output_manifest_path: Path,
) -> dict[str, Any]:
    """Validate Bronze batch datasets and persist Silver and quarantine Parquet."""
    bronze_manifest_path = Path(bronze_manifest_path)
    bronze_root = Path(bronze_root)
    silver_root = Path(silver_root)
    quarantine_root = Path(quarantine_root)
    output_manifest_path = Path(output_manifest_path)

    if not bronze_manifest_path.is_file():
        raise SilverBatchError(
            f"Bronze batch manifest not found: {bronze_manifest_path}"
        )

    bronze_manifest = _load_json(
        bronze_manifest_path,
        "Bronze batch manifest",
    )

    records = bronze_manifest.get("records")

    if (
        bronze_manifest.get("version") != 1
        or not isinstance(records, list)
        or not records
    ):
        raise SilverBatchError("Bronze batch manifest has an invalid structure.")

    if output_manifest_path.exists():
        output_manifest = _load_json(
            output_manifest_path,
            "Silver batch manifest",
        )
        if output_manifest.get("version") != 1 or not isinstance(
            output_manifest.get("records"), list
        ):
            raise SilverBatchError("Silver batch manifest has an invalid structure.")
    else:
        output_manifest = {"version": 1, "records": []}

    existing = {}

    for entry in output_manifest["records"]:
        if not isinstance(entry, dict):
            raise SilverBatchError("Silver manifest contains an invalid entry.")

        key = (entry.get("dataset"), entry.get("source_sha256"))

        if key in existing:
            raise SilverBatchError(
                "Silver manifest contains duplicate dataset entries."
            )

        existing[key] = entry

    bronze_records = {}
    for record in records:
        if not isinstance(record, dict):
            raise SilverBatchError("Bronze manifest contains an invalid entry.")

        dataset = record.get("dataset")
        if not isinstance(dataset, str) or not dataset:
            raise SilverBatchError("Bronze manifest contains an invalid dataset name.")

        if dataset in bronze_records:
            raise SilverBatchError(f"Duplicate Bronze dataset entry: {dataset}")

        bronze_records[dataset] = record

    # Read and individually validate every dataset before cross-dataset checks.
    clean_frames = {}
    initial_quarantine = {}
    source_metadata = {}

    for dataset, record in bronze_records.items():
        required = {
            "source_sha256",
            "parquet_file",
            "row_count",
            "parquet_sha256",
        }
        if not required.issubset(record):
            raise SilverBatchError(
                f"Bronze manifest entry for '{dataset}' is missing required fields."
            )

        checksum = record["source_sha256"]
        parquet_checksum = record["parquet_sha256"]

        if (
            not isinstance(checksum, str)
            or len(checksum) != 64
            or not isinstance(parquet_checksum, str)
            or len(parquet_checksum) != 64
        ):
            raise SilverBatchError(
                f"Bronze manifest contains invalid checksums for '{dataset}'."
            )

        relative_path = _safe_relative_path(
            record["parquet_file"],
            "Bronze Parquet path",
        )
        source_path = bronze_root / relative_path

        if not source_path.is_file():
            raise SilverBatchError(f"Bronze Parquet file not found: {source_path}")

        if calculate_sha256(source_path) != parquet_checksum:
            raise SilverBatchError(
                f"Bronze Parquet checksum mismatch for dataset '{dataset}'."
            )

        try:
            bronze_frame = pd.read_parquet(source_path, engine="pyarrow")
        except (OSError, ValueError, ImportError) as exc:
            raise SilverBatchError(
                f"Unable to read Bronze dataset '{dataset}': {exc}"
            ) from exc

        if len(bronze_frame) != record["row_count"]:
            raise SilverBatchError(
                f"Bronze row count mismatch for '{dataset}': "
                f"expected {record['row_count']}, found {len(bronze_frame)}."
            )

        valid, rejected = clean_and_validate_frame(dataset, bronze_frame)

        clean_frames[dataset] = valid
        initial_quarantine[dataset] = rejected
        source_metadata[dataset] = {
            "source_sha256": checksum,
            "source_file": record.get("source_file"),
            "bronze_file": relative_path.as_posix(),
            "input_rows": len(bronze_frame),
        }

    # Relationship validation requires the full set of accepted datasets.
    try:
        accepted, relationship_quarantine = validate_relationships(clean_frames)
    except (KeyError, ValueError, TypeError) as exc:
        raise SilverBatchError(
            f"Cross-dataset Silver validation failed: {exc}"
        ) from exc

    run_id = datetime.now(UTC).strftime("%Y%m%dT%H%M%S%fZ")
    results = []

    for dataset in clean_frames:
        metadata = source_metadata[dataset]
        checksum = metadata["source_sha256"]
        input_rows = metadata["input_rows"]

        valid = accepted[dataset]
        rejected = _combine_quarantine(
            initial_quarantine[dataset],
            relationship_quarantine.get(dataset, pd.DataFrame()),
        )

        if len(valid) + len(rejected) != input_rows:
            raise SilverBatchError(
                f"Silver row reconciliation failed for '{dataset}': "
                f"input={input_rows}, valid={len(valid)}, "
                f"quarantine={len(rejected)}."
            )

        manifest_key = (dataset, checksum)
        previous_entry = existing.get(manifest_key)

        if previous_entry:
            _verify_existing_output(
                previous_entry,
                silver_root,
                quarantine_root,
                checksum,
            )

            results.append(
                {
                    "dataset": dataset,
                    "input_rows": input_rows,
                    "valid_rows": previous_entry["valid_rows"],
                    "quarantine_rows": previous_entry["quarantine_rows"],
                    "status": "SKIPPED",
                }
            )
            continue

        silver_relative = Path("batch") / dataset / f"{dataset}_{checksum[:16]}.parquet"
        silver_path = silver_root / silver_relative

        quarantine_relative = None
        quarantine_checksum = None

        if silver_path.exists():
            raise SilverBatchError(
                f"Untracked Silver output already exists: {silver_path}"
            )

        _write_parquet_atomic(valid, silver_path)
        silver_checksum = calculate_sha256(silver_path)

        if not rejected.empty:
            quarantine_relative = (
                Path("silver")
                / "batch"
                / dataset
                / f"{dataset}_{checksum[:16]}.parquet"
            )
            quarantine_path = quarantine_root / quarantine_relative

            if quarantine_path.exists():
                raise SilverBatchError(
                    f"Untracked quarantine output already exists: {quarantine_path}"
                )

            _write_parquet_atomic(rejected, quarantine_path)
            quarantine_checksum = calculate_sha256(quarantine_path)

        entry = {
            "run_id": run_id,
            "dataset": dataset,
            "source_file": metadata["source_file"],
            "source_sha256": checksum,
            "bronze_file": metadata["bronze_file"],
            "input_rows": input_rows,
            "valid_rows": len(valid),
            "quarantine_rows": len(rejected),
            "silver_file": silver_relative.as_posix(),
            "silver_sha256": silver_checksum,
            "silver_column_count": len(valid.columns),
            "quarantine_file": (
                quarantine_relative.as_posix() if quarantine_relative else None
            ),
            "quarantine_sha256": quarantine_checksum,
            "processed_at_utc": datetime.now(UTC).isoformat(),
        }

        output_manifest["records"].append(entry)
        existing[manifest_key] = entry

        # Persist each completed dataset so an interrupted run can resume.
        _save_json_atomic(output_manifest_path, output_manifest)

        results.append(
            {
                "dataset": dataset,
                "input_rows": input_rows,
                "valid_rows": len(valid),
                "quarantine_rows": len(rejected),
                "status": "PROCESSED",
            }
        )

    return {
        "run_id": run_id,
        "datasets_found": len(results),
        "processed": sum(item["status"] == "PROCESSED" for item in results),
        "skipped": sum(item["status"] == "SKIPPED" for item in results),
        "total_input_rows": sum(item["input_rows"] for item in results),
        "total_valid_rows": sum(item["valid_rows"] for item in results),
        "total_quarantine_rows": sum(item["quarantine_rows"] for item in results),
        "results": results,
    }
