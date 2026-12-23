"""Apply CDC events to isolated FreshRoute target datasets."""

import hashlib
import json
import os
import tempfile
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

import pandas as pd

from freshroute.cdc.cdc_event import CDCEvent, CDCEventError

ENTITY_CONFIG = {
    "customers": {
        "primary_key": "customer_id",
        "unique_fields": ["email"],
    },
    "orders": {
        "primary_key": "order_id",
        "unique_fields": [],
    },
    "inventory": {
        "primary_key": "inventory_id",
        "unique_fields": ["store_id", "product_id"],
    },
    "payments": {
        "primary_key": "payment_id",
        "unique_fields": ["transaction_reference"],
    },
}


class CDCApplierError(ValueError):
    """Raised when CDC events cannot be safely applied."""


def _sha256(path: Path) -> str:
    """Calculate a file SHA-256 checksum."""
    digest = hashlib.sha256()

    with path.open("rb") as file:
        for chunk in iter(lambda: file.read(1024 * 1024), b""):
            digest.update(chunk)

    return digest.hexdigest()


def _json_value(value: Any) -> Any:
    """Convert pandas and NumPy values into JSON-compatible values."""
    if value is None or value is pd.NA or value is pd.NaT:
        return None

    if isinstance(value, dict):
        return {str(key): _json_value(item) for key, item in value.items()}

    if isinstance(value, (list, tuple)):
        return [_json_value(item) for item in value]

    if isinstance(value, (pd.Timestamp, datetime)):
        timestamp = pd.Timestamp(value)

        if timestamp.tzinfo is None:
            timestamp = timestamp.tz_localize("UTC")

        return timestamp.isoformat()

    if hasattr(value, "item") and callable(value.item):
        return _json_value(value.item())

    return value


def _business_record(record: dict[str, Any]) -> dict[str, Any]:
    """Remove technical metadata from a record."""
    return {
        key: _json_value(value)
        for key, value in record.items()
        if not key.startswith("_")
    }


def _records_match(
    actual: dict[str, Any],
    expected: dict[str, Any],
) -> bool:
    """Compare complete business records."""
    return _business_record(actual) == _business_record(expected)


def _read_manifest(path: Path) -> dict[str, dict[str, Any]]:
    """Read and validate the Silver manifest."""
    if not path.is_file():
        raise CDCApplierError(f"Silver manifest not found: {path}")

    try:
        with path.open("r", encoding="utf-8-sig") as file:
            manifest = json.load(file)
    except (OSError, json.JSONDecodeError) as exc:
        raise CDCApplierError(f"Could not read Silver manifest: {exc}") from exc

    if not isinstance(manifest, dict) or manifest.get("version") != 1:
        raise CDCApplierError("Unsupported Silver manifest version.")

    records = manifest.get("records")

    if not isinstance(records, list):
        raise CDCApplierError("Silver manifest records must be a list.")

    result = {}

    for record in records:
        if not isinstance(record, dict):
            raise CDCApplierError("Invalid Silver manifest record.")

        dataset = record.get("dataset")

        if not isinstance(dataset, str) or not dataset:
            raise CDCApplierError("Invalid dataset name in Silver manifest.")

        if dataset in result:
            raise CDCApplierError(f"Duplicate manifest dataset: {dataset}")

        result[dataset] = record

    return result


def _load_silver_dataset(
    dataset: str,
    silver_root: Path,
    manifest_record: dict[str, Any],
) -> pd.DataFrame:
    """Load an original Silver dataset and verify its checksum."""
    relative_path = Path(manifest_record.get("silver_file", ""))

    if relative_path.is_absolute() or ".." in relative_path.parts:
        raise CDCApplierError(f"Unsafe Silver path for {dataset}.")

    root = silver_root.resolve()
    source_path = (root / relative_path).resolve()

    if not source_path.is_relative_to(root):
        raise CDCApplierError(f"Silver path escapes root for {dataset}.")

    if not source_path.is_file():
        raise CDCApplierError(f"Silver file not found: {source_path}")

    expected_checksum = manifest_record.get("silver_sha256")

    if not expected_checksum:
        raise CDCApplierError(f"Missing Silver checksum for {dataset}.")

    if _sha256(source_path) != expected_checksum:
        raise CDCApplierError(f"Silver checksum mismatch for {dataset}.")

    dataframe = pd.read_parquet(source_path)

    primary_key = ENTITY_CONFIG[dataset]["primary_key"]

    if primary_key not in dataframe.columns:
        raise CDCApplierError(f"Missing primary key {primary_key} in {dataset}.")

    if dataframe[primary_key].isna().any():
        raise CDCApplierError(f"Null primary keys in {dataset}.")

    if dataframe[primary_key].duplicated().any():
        raise CDCApplierError(f"Duplicate primary keys in {dataset}.")

    expected_rows = manifest_record.get("valid_rows")

    if len(dataframe) != expected_rows:
        raise CDCApplierError(f"Silver row count mismatch for {dataset}.")

    return dataframe


def _validate_unique_constraints(
    dataset: str,
    dataframe: pd.DataFrame,
) -> None:
    """Validate primary and business uniqueness."""
    config = ENTITY_CONFIG[dataset]

    primary_key = config["primary_key"]

    if dataframe[primary_key].isna().any():
        raise CDCApplierError(f"{dataset}: null primary key detected.")

    if dataframe[primary_key].duplicated().any():
        raise CDCApplierError(f"{dataset}: duplicate primary key detected.")

    unique_fields = config["unique_fields"]

    if dataset == "inventory":
        if dataframe.duplicated(subset=unique_fields).any():
            raise CDCApplierError(
                "Inventory contains duplicate store-product combinations."
            )
    else:
        for field in unique_fields:
            if field not in dataframe.columns:
                raise CDCApplierError(f"{dataset}: missing unique field {field}.")

            values = dataframe[field].dropna()

            if values.duplicated().any():
                raise CDCApplierError(f"{dataset}: duplicate values in {field}.")


def _find_record(
    dataframe: pd.DataFrame,
    primary_key: str,
    entity_id: str,
) -> int | None:
    """Find a record by its primary key."""
    matches = dataframe.index[dataframe[primary_key].astype(str) == entity_id].tolist()

    if len(matches) > 1:
        raise CDCApplierError(f"Multiple records found for entity ID {entity_id}.")

    return matches[0] if matches else None


def _add_cdc_metadata(
    dataset: str,
    record: dict[str, Any],
    event: CDCEvent,
    source_checksum: str,
) -> dict[str, Any]:
    """Populate Silver lineage columns for inserted records."""
    result = dict(record)

    result["_source_file"] = "cdc_events.jsonl"
    result["_source_sha256"] = source_checksum
    result["_ingestion_run_id"] = event.event_id
    result["_ingested_at_utc"] = event.event_timestamp.isoformat()
    result["_record_source"] = "cdc"

    return result


def _apply_event(
    event: CDCEvent,
    datasets: dict[str, pd.DataFrame],
    source_checksum: str,
) -> None:
    """Apply one CDC event to its corresponding in-memory dataset."""

    dataset = event.entity_type

    if dataset not in ENTITY_CONFIG:
        raise CDCApplierError(f"Unsupported CDC entity type: {dataset}.")

    dataframe = datasets[dataset]
    config = ENTITY_CONFIG[dataset]
    primary_key = config["primary_key"]

    before_record = event.payload.get("before")

    if event.operation != "INSERT":
        if not isinstance(before_record, dict):
            raise CDCApplierError(
                f"{event.operation} event for {dataset} must contain a before image."
            )
        if str(before_record.get(primary_key)) != event.entity_id:
            raise CDCApplierError(f"{event.event_id}: before-image entity ID mismatch.")

    if event.operation == "INSERT":
        before = event.payload.get("before")
        after = event.payload.get("after")

        if before is not None or not isinstance(after, dict):
            raise CDCApplierError(f"{event.event_id}: invalid INSERT payload.")

        if str(after.get(primary_key)) != event.entity_id:
            raise CDCApplierError(f"{event.event_id}: INSERT entity ID mismatch.")

        if _find_record(dataframe, primary_key, event.entity_id) is not None:
            raise CDCApplierError(
                f"{event.event_id}: INSERT primary key already exists."
            )

        expected_columns = set(_business_record(dataframe.iloc[0].to_dict()))
        if set(after) != expected_columns:
            raise CDCApplierError(f"{event.event_id}: INSERT payload schema mismatch.")

        inserted = _add_cdc_metadata(dataset, after, event, source_checksum)
        inserted_frame = pd.DataFrame([inserted])

        for column in dataframe.columns:
            if column not in inserted_frame.columns:
                raise CDCApplierError(
                    f"{event.event_id}: INSERT is missing column {column}."
                )

            original_dtype = dataframe[column].dtype

            try:
                if pd.api.types.is_datetime64_any_dtype(original_dtype):
                    inserted_frame[column] = pd.to_datetime(
                        inserted_frame[column], utc=True
                    ).astype(original_dtype)
                else:
                    inserted_frame[column] = inserted_frame[column].astype(
                        original_dtype
                    )
            except (TypeError, ValueError) as exc:
                raise CDCApplierError(
                    f"{event.event_id}: cannot convert INSERT column "
                    f"{column} to {original_dtype}."
                ) from exc

        datasets[dataset] = pd.concat([dataframe, inserted_frame], ignore_index=True)

    elif event.operation == "UPDATE":
        before = event.payload.get("before")
        after = event.payload.get("after")

        if not isinstance(before, dict) or not isinstance(after, dict):
            raise CDCApplierError(f"{event.event_id}: invalid UPDATE payload.")

        if str(after.get(primary_key)) != event.entity_id:
            raise CDCApplierError(
                f"{event.event_id}: UPDATE cannot change its primary key."
            )

        index = _find_record(dataframe, primary_key, event.entity_id)
        if index is None:
            raise CDCApplierError(f"{event.event_id}: UPDATE target does not exist.")

        current = dataframe.loc[index].to_dict()
        if not _records_match(current, before):
            raise CDCApplierError(
                f"{event.event_id}: UPDATE before image does not match target."
            )

        if set(after) != set(_business_record(current)):
            raise CDCApplierError(f"{event.event_id}: UPDATE payload schema mismatch.")

        for column, value in after.items():
            if (
                pd.api.types.is_datetime64_any_dtype(dataframe[column])
                and value is not None
            ):
                value = pd.to_datetime(value, utc=True)
            dataframe.at[index, column] = value

        datasets[dataset] = dataframe

    elif event.operation == "DELETE":
        before = event.payload.get("before")
        after = event.payload.get("after")

        if not isinstance(before, dict) or after is not None:
            raise CDCApplierError(f"{event.event_id}: invalid DELETE payload.")

        index = _find_record(dataframe, primary_key, event.entity_id)
        if index is None:
            raise CDCApplierError(f"{event.event_id}: DELETE target does not exist.")

        current = dataframe.loc[index].to_dict()
        if not _records_match(current, before):
            raise CDCApplierError(
                f"{event.event_id}: DELETE before image does not match target."
            )

        datasets[dataset] = dataframe.drop(index=index).reset_index(drop=True)

    else:
        raise CDCApplierError(
            f"{event.event_id}: unsupported operation {event.operation}."
        )

    _validate_unique_constraints(dataset, datasets[dataset])


def _write_parquet_atomic(
    dataframe: pd.DataFrame,
    output_path: Path,
) -> None:
    """Write a Parquet file using an atomic replacement."""
    output_path.parent.mkdir(parents=True, exist_ok=True)
    temporary_path = None

    try:
        with tempfile.NamedTemporaryFile(
            suffix=".parquet",
            prefix=f".{output_path.stem}.",
            dir=output_path.parent,
            delete=False,
        ) as temporary_file:
            temporary_path = Path(temporary_file.name)

        dataframe.to_parquet(
            temporary_path,
            index=False,
            engine="pyarrow",
            compression="snappy",
        )

        os.replace(temporary_path, output_path)

    except OSError as exc:
        raise CDCApplierError(
            f"Could not write CDC output {output_path}: {exc}"
        ) from exc

    finally:
        if temporary_path is not None and temporary_path.exists():
            temporary_path.unlink()


def apply_cdc_events(
    silver_manifest_path: Path,
    silver_root: Path,
    events_path: Path,
    output_root: Path,
) -> dict[str, Any]:
    """Rebuild CDC targets from Silver and replay the complete event stream."""
    silver_manifest_path = Path(silver_manifest_path)
    silver_root = Path(silver_root)
    events_path = Path(events_path)
    output_root = Path(output_root)

    if not events_path.is_file():
        raise CDCApplierError(f"CDC event file not found: {events_path}")

    event_checksum = _sha256(events_path)

    manifest_records = _read_manifest(silver_manifest_path)

    datasets = {}

    for dataset in ENTITY_CONFIG:
        if dataset not in manifest_records:
            raise CDCApplierError(f"Dataset {dataset} missing from Silver manifest.")

        datasets[dataset] = _load_silver_dataset(
            dataset,
            silver_root,
            manifest_records[dataset],
        )

    events = []
    seen_event_ids = set()

    try:
        with events_path.open("r", encoding="utf-8-sig") as file:
            for line_number, line in enumerate(file, start=1):
                if not line.strip():
                    continue

                try:
                    event = CDCEvent.from_json(line)
                except CDCEventError as exc:
                    raise CDCApplierError(
                        f"Invalid CDC event at line {line_number}: {exc}"
                    ) from exc

                if event.event_id in seen_event_ids:
                    raise CDCApplierError(f"Duplicate event ID: {event.event_id}")

                seen_event_ids.add(event.event_id)
                events.append(event)

    except OSError as exc:
        raise CDCApplierError(f"Could not read CDC events: {exc}") from exc

    previous_timestamp = None

    for event in events:
        if previous_timestamp is not None:
            if event.event_timestamp < previous_timestamp:
                raise CDCApplierError("CDC events must be ordered by event timestamp.")

        previous_timestamp = event.event_timestamp

        _apply_event(
            event,
            datasets,
            event_checksum,
        )

    output_root.mkdir(parents=True, exist_ok=True)

    applied_at = datetime.now(UTC).isoformat()
    ledger = []
    dataset_summary = {}

    for dataset, dataframe in datasets.items():
        _validate_unique_constraints(dataset, dataframe)

        output_path = output_root / dataset / f"{dataset}.parquet"

        _write_parquet_atomic(dataframe, output_path)

        ledger.append(
            {
                "dataset": dataset,
                "row_count": len(dataframe),
                "parquet_file": str(output_path.relative_to(output_root)),
                "parquet_sha256": _sha256(output_path),
            }
        )

        dataset_summary[dataset] = {
            "row_count": len(dataframe),
            "output_file": str(output_path),
        }

    ledger_document = {
        "version": 1,
        "event_file_sha256": event_checksum,
        "events_applied": len(events),
        "event_ids": [event.event_id for event in events],
        "applied_at_utc": applied_at,
    }

    manifest_document = {
        "version": 1,
        "events_applied": len(events),
        "operation_counts": {
            operation: sum(event.operation == operation for event in events)
            for operation in ("INSERT", "UPDATE", "DELETE")
        },
        "datasets": ledger,
        "applied_at_utc": applied_at,
    }

    for filename, document in (
        ("event_ledger.json", ledger_document),
        ("manifest.json", manifest_document),
    ):
        output_path = output_root / filename
        output_path.parent.mkdir(parents=True, exist_ok=True)

        temporary_path = output_path.with_suffix(".tmp")

        try:
            with temporary_path.open("w", encoding="utf-8") as file:
                json.dump(document, file, indent=2)
                file.write("\n")
                file.flush()
                os.fsync(file.fileno())

            os.replace(temporary_path, output_path)

        except OSError as exc:
            raise CDCApplierError(
                f"Could not save CDC metadata file {filename}: {exc}"
            ) from exc

        finally:
            if temporary_path.exists():
                temporary_path.unlink()

    return {
        "events_read": len(events),
        "events_applied": len(events),
        "operation_counts": manifest_document["operation_counts"],
        "datasets": dataset_summary,
        "output_root": str(output_root.resolve()),
    }
