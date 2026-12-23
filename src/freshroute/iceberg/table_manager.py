"""Create and load local Apache Iceberg tables from Silver Parquet datasets."""

import hashlib
import json
from pathlib import Path
from typing import Any

import pyarrow as pa
import pyarrow.parquet as pq
from pyiceberg.catalog import Catalog

from freshroute.iceberg.catalog import DEFAULT_NAMESPACE, get_catalog

PROJECT_ROOT = Path(__file__).resolve().parents[3]
SILVER_ROOT = PROJECT_ROOT / "data" / "silver" / "parquet"
SILVER_MANIFEST_PATH = (
    PROJECT_ROOT / "data" / "checkpoints" / "silver_batch_manifest.json"
)

ICEBERG_NAMESPACE = DEFAULT_NAMESPACE
SOURCE_HASH_PROPERTY = "freshroute.source.sha256"
SOURCE_ROWS_PROPERTY = "freshroute.source.rows"


class IcebergTableError(Exception):
    """Raised when Iceberg table creation or verification fails."""


def _sha256(path: Path) -> str:
    """Return the SHA-256 checksum of a file."""
    digest = hashlib.sha256()

    with path.open("rb") as file:
        for chunk in iter(lambda: file.read(1024 * 1024), b""):
            digest.update(chunk)

    return digest.hexdigest()


def _load_manifest(path: Path) -> list[dict[str, Any]]:
    """Load and validate the Silver batch manifest."""
    if not path.is_file():
        raise IcebergTableError(f"Silver manifest does not exist: {path}")

    try:
        manifest = json.loads(path.read_text(encoding="utf-8"))
    except (OSError, json.JSONDecodeError) as exc:
        raise IcebergTableError(f"Could not read Silver manifest: {exc}") from exc

    if not isinstance(manifest, dict) or manifest.get("version") != 1:
        raise IcebergTableError("Unsupported Silver manifest format.")

    records = manifest.get("records")

    if not isinstance(records, list) or not records:
        raise IcebergTableError("Silver manifest contains no dataset records.")

    datasets: set[str] = set()

    for record in records:
        if not isinstance(record, dict):
            raise IcebergTableError("Invalid dataset record in Silver manifest.")

        dataset = record.get("dataset")
        if not isinstance(dataset, str) or not dataset.strip():
            raise IcebergTableError("A manifest record has no valid dataset name.")

        if dataset in datasets:
            raise IcebergTableError(f"Duplicate dataset in manifest: {dataset}")

        datasets.add(dataset)

        for field in ("silver_file", "silver_sha256", "valid_rows"):
            if field not in record:
                raise IcebergTableError(
                    f"Manifest record for {dataset} is missing {field}."
                )

        if not isinstance(record["valid_rows"], int) or record["valid_rows"] < 0:
            raise IcebergTableError(f"Invalid valid_rows for dataset {dataset}.")

        if (
            not isinstance(record["silver_sha256"], str)
            or len(record["silver_sha256"]) != 64
        ):
            raise IcebergTableError(f"Invalid SHA-256 value for dataset {dataset}.")

    return records


def _resolve_silver_file(relative_path: str) -> Path:
    """Resolve a manifest path and prevent access outside the Silver root."""
    relative = Path(relative_path)

    if relative.is_absolute() or ".." in relative.parts:
        raise IcebergTableError(f"Unsafe Silver manifest path: {relative_path}")

    root = SILVER_ROOT.resolve()
    source = (root / relative).resolve()

    if not source.is_relative_to(root):
        raise IcebergTableError(
            f"Silver file resolves outside the Silver root: {relative_path}"
        )

    if not source.is_file():
        raise IcebergTableError(f"Silver Parquet file does not exist: {source}")

    return source


def _load_source_table(record: dict[str, Any]) -> tuple[pa.Table, str]:
    """Read and validate one Silver Parquet dataset."""
    dataset = record["dataset"]
    source_path = _resolve_silver_file(record["silver_file"])

    actual_checksum = _sha256(source_path)
    expected_checksum = record["silver_sha256"]

    if actual_checksum != expected_checksum:
        raise IcebergTableError(
            f"Silver checksum mismatch for {dataset}: "
            f"expected {expected_checksum}, got {actual_checksum}."
        )

    try:
        source_table = pq.read_table(source_path)
    except Exception as exc:
        raise IcebergTableError(
            f"Could not read Silver Parquet for {dataset}: {exc}"
        ) from exc

    expected_rows = record["valid_rows"]

    if source_table.num_rows != expected_rows:
        raise IcebergTableError(
            f"Silver row-count mismatch for {dataset}: "
            f"manifest={expected_rows}, file={source_table.num_rows}."
        )

    if source_table.num_columns == 0:
        raise IcebergTableError(f"Silver dataset {dataset} has no columns.")

    return source_table, actual_checksum


def _verify_existing_table(
    table: Any,
    dataset: str,
    source_table: pa.Table,
    source_checksum: str,
) -> str:
    """Verify an existing Iceberg table without appending duplicate data."""
    properties = table.properties

    stored_checksum = properties.get(SOURCE_HASH_PROPERTY)
    if stored_checksum != source_checksum:
        raise IcebergTableError(
            f"Iceberg table {dataset} was created from a different "
            "Silver source checksum. Manual review is required."
        )

    stored_rows = properties.get(SOURCE_ROWS_PROPERTY)
    if stored_rows != str(source_table.num_rows):
        raise IcebergTableError(f"Iceberg source row metadata mismatch for {dataset}.")

    try:
        actual_rows = table.scan().to_arrow().num_rows
    except Exception as exc:
        raise IcebergTableError(
            f"Could not verify Iceberg table {dataset}: {exc}"
        ) from exc

    if actual_rows != source_table.num_rows:
        raise IcebergTableError(
            f"Iceberg row-count mismatch for {dataset}: "
            f"expected={source_table.num_rows}, actual={actual_rows}."
        )

    return "VERIFIED_EXISTING"


def create_iceberg_tables(
    catalog: Catalog | None = None,
) -> dict[str, Any]:
    """Create Iceberg tables from all datasets in the Silver manifest."""
    active_catalog = catalog or get_catalog()
    records = _load_manifest(SILVER_MANIFEST_PATH)

    namespace = (ICEBERG_NAMESPACE,)
    namespaces = active_catalog.list_namespaces()

    if namespace not in namespaces:
        raise IcebergTableError(
            f"Iceberg namespace does not exist: {ICEBERG_NAMESPACE}"
        )

    results: list[dict[str, Any]] = []

    for record in records:
        dataset = record["dataset"]
        identifier = (ICEBERG_NAMESPACE, dataset)

        source_table, source_checksum = _load_source_table(record)

        if active_catalog.table_exists(identifier):
            table = active_catalog.load_table(identifier)
            status = _verify_existing_table(
                table,
                dataset,
                source_table,
                source_checksum,
            )
        else:
            try:
                table = active_catalog.create_table(
                    identifier=identifier,
                    schema=source_table.schema,
                    properties={
                        "format-version": "2",
                        "write.parquet.compression-codec": "snappy",
                        SOURCE_HASH_PROPERTY: source_checksum,
                        SOURCE_ROWS_PROPERTY: str(source_table.num_rows),
                    },
                )
                table.append(source_table)
            except Exception as exc:
                raise IcebergTableError(
                    f"Failed to create or load Iceberg table {dataset}: {exc}"
                ) from exc

            status = "CREATED"

            actual_rows = table.scan().to_arrow().num_rows
            if actual_rows != source_table.num_rows:
                raise IcebergTableError(
                    f"Post-load row-count mismatch for {dataset}: "
                    f"expected={source_table.num_rows}, actual={actual_rows}."
                )

        results.append(
            {
                "dataset": dataset,
                "table": f"{ICEBERG_NAMESPACE}.{dataset}",
                "rows": source_table.num_rows,
                "columns": source_table.num_columns,
                "status": status,
            }
        )

    return {
        "namespace": ICEBERG_NAMESPACE,
        "datasets": len(results),
        "total_rows": sum(item["rows"] for item in results),
        "created": sum(item["status"] == "CREATED" for item in results),
        "verified_existing": sum(
            item["status"] == "VERIFIED_EXISTING" for item in results
        ),
        "results": results,
    }
