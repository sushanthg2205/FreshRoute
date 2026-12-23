"""Reliable, idempotent batch ingestion for FreshRoute."""

import csv
import hashlib
import json
import shutil
import tempfile
from datetime import UTC, datetime
from pathlib import Path
from typing import Any


class BatchIngestionError(Exception):
    """Raised when batch ingestion cannot safely process a source file."""


def calculate_sha256(file_path: Path) -> str:
    """Calculate a file's SHA-256 checksum."""
    digest = hashlib.sha256()

    with file_path.open("rb") as file:
        for chunk in iter(lambda: file.read(1024 * 1024), b""):
            digest.update(chunk)

    return digest.hexdigest()


def inspect_csv(file_path: Path) -> tuple[list[str], int]:
    """Validate CSV structure and return its columns and data row count."""
    try:
        with file_path.open(
            "r",
            encoding="utf-8-sig",
            newline="",
        ) as file:
            reader = csv.reader(file)

            try:
                headers = next(reader)
            except StopIteration as exc:
                raise BatchIngestionError(
                    f"CSV file is empty: {file_path.name}"
                ) from exc

            if not headers or any(not column.strip() for column in headers):
                raise BatchIngestionError(
                    f"CSV contains empty column names: {file_path.name}"
                )

            if len(headers) != len(set(headers)):
                raise BatchIngestionError(
                    f"CSV contains duplicate column names: {file_path.name}"
                )

            row_count = 0

            for line_number, row in enumerate(reader, start=2):
                if len(row) != len(headers):
                    raise BatchIngestionError(
                        f"{file_path.name}: invalid column count "
                        f"at line {line_number}; expected {len(headers)}, "
                        f"found {len(row)}."
                    )

                row_count += 1

            if row_count == 0:
                raise BatchIngestionError(
                    f"CSV contains headers but no data rows: {file_path.name}"
                )

            return headers, row_count

    except UnicodeDecodeError as exc:
        raise BatchIngestionError(f"CSV is not valid UTF-8: {file_path.name}") from exc
    except csv.Error as exc:
        raise BatchIngestionError(
            f"Unable to parse CSV {file_path.name}: {exc}"
        ) from exc


def load_manifest(manifest_path: Path) -> dict[str, Any]:
    """Load the ingestion manifest or create an empty manifest."""
    if not manifest_path.exists():
        return {"version": 1, "ingestions": []}

    try:
        manifest = json.loads(manifest_path.read_text(encoding="utf-8"))
    except (json.JSONDecodeError, OSError) as exc:
        raise BatchIngestionError(f"Unable to read ingestion manifest: {exc}") from exc

    if (
        not isinstance(manifest, dict)
        or manifest.get("version") != 1
        or not isinstance(manifest.get("ingestions"), list)
    ):
        raise BatchIngestionError("Ingestion manifest has an invalid structure.")

    return manifest


def save_manifest(
    manifest_path: Path,
    manifest: dict[str, Any],
) -> None:
    """Write the manifest atomically."""
    manifest_path.parent.mkdir(parents=True, exist_ok=True)

    temporary_path = None

    try:
        with tempfile.NamedTemporaryFile(
            mode="w",
            encoding="utf-8",
            newline="\n",
            dir=manifest_path.parent,
            suffix=".tmp",
            delete=False,
        ) as temporary_file:
            json.dump(manifest, temporary_file, indent=2)
            temporary_file.write("\n")
            temporary_path = Path(temporary_file.name)

        temporary_path.replace(manifest_path)

    finally:
        if temporary_path and temporary_path.exists():
            temporary_path.unlink()


def copy_atomically(source: Path, destination: Path) -> None:
    """Copy a file without exposing a partially written destination."""
    destination.parent.mkdir(parents=True, exist_ok=True)
    temporary_path = None

    try:
        with tempfile.NamedTemporaryFile(
            dir=destination.parent,
            prefix=".ingestion_",
            suffix=".tmp",
            delete=False,
        ) as temporary_file:
            temporary_path = Path(temporary_file.name)

        shutil.copyfile(source, temporary_path)
        temporary_path.replace(destination)

    finally:
        if temporary_path and temporary_path.exists():
            temporary_path.unlink()


def ingest_batch(
    raw_dir: Path,
    bronze_dir: Path,
    manifest_path: Path,
) -> dict[str, Any]:
    """Ingest CSV files into Bronze with content-based idempotency."""
    raw_dir = Path(raw_dir)
    bronze_dir = Path(bronze_dir)
    manifest_path = Path(manifest_path)

    if not raw_dir.exists() or not raw_dir.is_dir():
        raise BatchIngestionError(f"Raw data directory does not exist: {raw_dir}")

    source_files = sorted(raw_dir.glob("*.csv"))

    if not source_files:
        raise BatchIngestionError(f"No CSV source files found in: {raw_dir}")

    manifest = load_manifest(manifest_path)

    existing_entries = {
        (entry["dataset"], entry["sha256"])
        for entry in manifest["ingestions"]
        if isinstance(entry, dict) and "dataset" in entry and "sha256" in entry
    }

    run_id = datetime.now(UTC).strftime("%Y%m%dT%H%M%S%fZ")
    results = []

    for source_file in source_files:
        dataset = source_file.stem
        headers, row_count = inspect_csv(source_file)
        checksum = calculate_sha256(source_file)

        destination = bronze_dir / "batch" / dataset / f"{dataset}_{checksum[:16]}.csv"

        manifest_key = (dataset, checksum)
        already_ingested = manifest_key in existing_entries

        if destination.exists():
            if calculate_sha256(destination) != checksum:
                raise BatchIngestionError(
                    f"Bronze file checksum mismatch: {destination}"
                )
        else:
            copy_atomically(source_file, destination)

        if not already_ingested:
            entry = {
                "run_id": run_id,
                "dataset": dataset,
                "source_file": source_file.name,
                "sha256": checksum,
                "row_count": row_count,
                "column_count": len(headers),
                "columns": headers,
                "bronze_file": destination.relative_to(bronze_dir).as_posix(),
                "ingested_at_utc": datetime.now(UTC).isoformat(),
            }

            manifest["ingestions"].append(entry)
            existing_entries.add(manifest_key)
            status = "INGESTED"
        else:
            status = "SKIPPED"

        results.append(
            {
                "dataset": dataset,
                "rows": row_count,
                "status": status,
                "bronze_file": str(destination),
            }
        )

    save_manifest(manifest_path, manifest)

    return {
        "run_id": run_id,
        "datasets_found": len(source_files),
        "ingested": sum(item["status"] == "INGESTED" for item in results),
        "skipped": sum(item["status"] == "SKIPPED" for item in results),
        "total_rows": sum(item["rows"] for item in results),
        "results": results,
    }
