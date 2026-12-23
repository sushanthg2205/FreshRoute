"""Generate deterministic CDC events from FreshRoute Silver Parquet data."""

import hashlib
import json
import os
import random
import tempfile
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any

import pandas as pd

from freshroute.cdc.cdc_event import CDCEvent

ENTITY_CONFIG = {
    "customers": {
        "primary_key": "customer_id",
        "update_field": "city",
    },
    "orders": {
        "primary_key": "order_id",
        "update_field": "order_status",
    },
    "inventory": {
        "primary_key": "inventory_id",
        "update_field": "available_quantity",
    },
    "payments": {
        "primary_key": "payment_id",
        "update_field": "payment_status",
    },
}

EVENT_TIME = datetime(2026, 12, 23, 10, 0, tzinfo=UTC)
EVENT_SOURCE = "freshroute_silver_cdc_simulator"


class CDCGeneratorError(ValueError):
    """Raised when CDC event generation fails."""


def _file_sha256(path: Path) -> str:
    """Calculate the SHA-256 checksum of a file."""
    digest = hashlib.sha256()

    with path.open("rb") as file:
        for chunk in iter(lambda: file.read(1024 * 1024), b""):
            digest.update(chunk)

    return digest.hexdigest()


def _json_safe(value: Any) -> Any:
    """Convert pandas and Python values into JSON-compatible values."""
    if value is pd.NA or value is pd.NaT:
        return None

    if isinstance(value, dict):
        return {str(key): _json_safe(item) for key, item in value.items()}

    if isinstance(value, (list, tuple)):
        return [_json_safe(item) for item in value]

    if isinstance(value, (pd.Timestamp, datetime)):
        timestamp = pd.Timestamp(value)

        if timestamp.tzinfo is None:
            timestamp = timestamp.tz_localize("UTC")

        return timestamp.isoformat()

    if not isinstance(value, (str, bytes)):
        missing = pd.isna(value)
        if isinstance(missing, bool) and missing:
            return None
        if hasattr(missing, "item") and missing.item():
            return None

    if hasattr(value, "item") and callable(value.item):
        return value.item()

    return value


def _business_record(record: dict[str, Any]) -> dict[str, Any]:
    """Remove Silver technical metadata from an event payload."""
    return {
        key: _json_safe(value)
        for key, value in record.items()
        if not key.startswith("_")
    }


def _event_id(dataset: str, operation: str, entity_id: str) -> str:
    """Create a deterministic event ID."""
    raw_value = f"{dataset}|{operation}|{entity_id}"
    digest = hashlib.sha256(raw_value.encode("utf-8")).hexdigest()
    return f"CDC-{digest[:16]}"


def _updated_record(
    dataset: str,
    record: dict[str, Any],
    event_timestamp: datetime,
) -> dict[str, Any]:
    """Create a synthetic UPDATE without modifying the source record."""
    updated = dict(record)

    if dataset == "customers":
        updated["city"] = "Bengaluru" if record["city"] == "Hyderabad" else "Hyderabad"
        updated["updated_at"] = event_timestamp.isoformat()

    elif dataset == "orders":
        updated["order_status"] = (
            "CANCELLED" if record["order_status"] == "DELIVERED" else "DELIVERED"
        )
        updated["updated_at"] = event_timestamp.isoformat()

    elif dataset == "inventory":
        updated["available_quantity"] = record["available_quantity"] + 1
        updated["last_updated"] = event_timestamp.isoformat()

    elif dataset == "payments":
        updated["payment_status"] = (
            "FAILED" if record["payment_status"] == "SUCCESS" else "SUCCESS"
        )

    return updated


def _inserted_record(
    dataset: str,
    record: dict[str, Any],
    sequence: int,
    dataframe: pd.DataFrame,
) -> dict[str, Any]:
    """Create a new entity without violating business uniqueness."""
    inserted = dict(record)

    primary_key = ENTITY_CONFIG[dataset]["primary_key"]
    inserted[primary_key] = f"CDCNEW{sequence:06d}"

    if dataset == "customers":
        inserted["customer_name"] = f"CDC Customer {sequence:06d}"
        inserted["email"] = f"cdcnew{sequence:06d}@example.com"

    elif dataset == "inventory":
        store_id = record["store_id"]

        used_products = set(
            dataframe.loc[
                dataframe["store_id"] == store_id,
                "product_id",
            ]
            .dropna()
            .astype(str)
        )

        all_products = dataframe["product_id"].dropna().astype(str).unique().tolist()

        available_products = [
            product_id for product_id in all_products if product_id not in used_products
        ]

        if not available_products:
            raise CDCGeneratorError(
                f"No unused product is available for store {store_id!r}."
            )

        inserted["product_id"] = available_products[0]

    elif dataset == "payments":
        inserted["transaction_reference"] = f"CDCTXN{sequence:06d}"

    return inserted


def _read_silver_dataset(
    dataset: str,
    silver_root: Path,
    manifest_records: dict[str, dict[str, Any]],
) -> pd.DataFrame:
    """Load and validate one Silver Parquet dataset."""
    if dataset not in manifest_records:
        raise CDCGeneratorError(
            f"Dataset {dataset!r} is missing from the Silver manifest."
        )

    manifest_record = manifest_records[dataset]
    relative_path = Path(manifest_record["silver_file"])

    if relative_path.is_absolute() or ".." in relative_path.parts:
        raise CDCGeneratorError(f"Unsafe Silver path for dataset {dataset!r}.")

    root = silver_root.resolve()
    path = (root / relative_path).resolve()

    if not path.is_relative_to(root):
        raise CDCGeneratorError(
            f"Silver path escapes the configured root: {relative_path}"
        )

    if not path.is_file():
        raise CDCGeneratorError(f"Silver Parquet file not found: {path}")

    expected_checksum = manifest_record.get("silver_sha256")
    if expected_checksum:
        actual_checksum = _file_sha256(path)
        if actual_checksum != expected_checksum:
            raise CDCGeneratorError(
                f"Silver checksum mismatch for dataset {dataset!r}."
            )

    dataframe = pd.read_parquet(path)
    primary_key = ENTITY_CONFIG[dataset]["primary_key"]

    if primary_key not in dataframe.columns:
        raise CDCGeneratorError(f"Missing primary key {primary_key!r} in {dataset!r}.")

    if dataframe.empty:
        raise CDCGeneratorError(f"Silver dataset {dataset!r} is empty.")

    if dataframe[primary_key].isna().any():
        raise CDCGeneratorError(f"Dataset {dataset!r} contains null primary keys.")

    if dataframe[primary_key].duplicated().any():
        raise CDCGeneratorError(f"Dataset {dataset!r} contains duplicate primary keys.")

    return dataframe


def generate_cdc_events(
    silver_manifest_path: Path,
    silver_root: Path,
    output_path: Path,
    seed: int = 42,
) -> dict[str, Any]:
    """Generate INSERT, UPDATE, and DELETE events for four datasets."""
    if isinstance(seed, bool) or not isinstance(seed, int) or seed < 0:
        raise CDCGeneratorError("Seed must be a non-negative integer.")

    silver_manifest_path = Path(silver_manifest_path)
    silver_root = Path(silver_root)
    output_path = Path(output_path)

    if not silver_manifest_path.is_file():
        raise CDCGeneratorError(f"Silver manifest not found: {silver_manifest_path}")

    try:
        with silver_manifest_path.open("r", encoding="utf-8") as file:
            manifest = json.load(file)
    except (OSError, json.JSONDecodeError) as exc:
        raise CDCGeneratorError(f"Could not read Silver manifest: {exc}") from exc

    if not isinstance(manifest, dict) or manifest.get("version") != 1:
        raise CDCGeneratorError("Unsupported Silver manifest format.")

    records = manifest.get("records")

    if not isinstance(records, list):
        raise CDCGeneratorError("Silver manifest must contain a records list.")

    manifest_records: dict[str, dict[str, Any]] = {}

    for record in records:
        if not isinstance(record, dict):
            raise CDCGeneratorError("Invalid Silver manifest record.")

        dataset = record.get("dataset")

        if not isinstance(dataset, str) or not dataset:
            raise CDCGeneratorError(
                "Silver manifest record has an invalid dataset name."
            )

        if dataset in manifest_records:
            raise CDCGeneratorError(
                f"Duplicate dataset {dataset!r} in Silver manifest."
            )

        manifest_records[dataset] = record

    rng = random.Random(seed)
    events: list[CDCEvent] = []
    operation_counts = {
        "INSERT": 0,
        "UPDATE": 0,
        "DELETE": 0,
    }
    dataset_counts: dict[str, int] = {}

    sequence = 0

    for dataset, config in ENTITY_CONFIG.items():
        dataframe = _read_silver_dataset(
            dataset,
            silver_root,
            manifest_records,
        )

        update_field = config["update_field"]

        if update_field not in dataframe.columns:
            raise CDCGeneratorError(
                f"Missing update field {update_field!r} in {dataset!r}."
            )

        if len(dataframe) < 3:
            raise CDCGeneratorError(
                f"Dataset {dataset!r} needs at least three records."
            )

        selected_indexes = rng.sample(range(len(dataframe)), 3)
        selected_records = [
            _business_record(dataframe.iloc[index].to_dict())
            for index in selected_indexes
        ]

        source_record = selected_records[0]
        primary_key = config["primary_key"]

        for operation in ("INSERT", "UPDATE", "DELETE"):
            sequence += 1
            event_timestamp = EVENT_TIME + timedelta(seconds=sequence)

            if operation == "INSERT":
                after = _inserted_record(
                    dataset,
                    source_record,
                    sequence,
                    dataframe,
                )
                before = None
                entity_id = str(after[primary_key])

            elif operation == "UPDATE":
                before = selected_records[1]
                after = _updated_record(
                    dataset,
                    before,
                    event_timestamp,
                )
                entity_id = str(before[primary_key])

            else:
                before = selected_records[2]
                after = None
                entity_id = str(before[primary_key])

            payload = {
                "before": before,
                "after": after,
            }

            event = CDCEvent(
                event_id=_event_id(dataset, operation, entity_id),
                operation=operation,
                entity_type=dataset,
                entity_id=entity_id,
                event_timestamp=event_timestamp,
                source=EVENT_SOURCE,
                payload=payload,
            )

            events.append(event)
            operation_counts[operation] += 1

        dataset_counts[dataset] = 3

    output_path.parent.mkdir(parents=True, exist_ok=True)
    temporary_path: Path | None = None

    try:
        with tempfile.NamedTemporaryFile(
            mode="w",
            encoding="utf-8",
            newline="\n",
            dir=output_path.parent,
            prefix=f".{output_path.name}.",
            suffix=".tmp",
            delete=False,
        ) as temporary_file:
            temporary_path = Path(temporary_file.name)

            for event in events:
                temporary_file.write(event.to_json() + "\n")

            temporary_file.flush()
            os.fsync(temporary_file.fileno())

        os.replace(temporary_path, output_path)

    except OSError as exc:
        raise CDCGeneratorError(f"Could not write CDC event output: {exc}") from exc

    finally:
        if temporary_path is not None and temporary_path.exists():
            temporary_path.unlink()

    return {
        "events_generated": len(events),
        "operation_counts": operation_counts,
        "dataset_counts": dataset_counts,
        "output_file": str(output_path.resolve()),
        "seed": seed,
    }
