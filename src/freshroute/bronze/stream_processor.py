"""Convert JSONL streaming events into resumable Bronze Parquet batches."""

import hashlib
import json
import os
import tempfile
import uuid
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

import pyarrow as pa
import pyarrow.parquet as pq

from freshroute.ingestion.stream_event import StreamEvent


class BronzeStreamError(RuntimeError):
    """Raised when streaming Bronze processing fails."""


def _calculate_sha256(path: Path) -> str:
    """Calculate the SHA-256 checksum of a source file."""
    digest = hashlib.sha256()

    with path.open("rb") as source_file:
        for chunk in iter(lambda: source_file.read(1024 * 1024), b""):
            digest.update(chunk)

    return digest.hexdigest()


def _load_first_event(path: Path) -> StreamEvent:
    """Read and validate the first event."""
    try:
        with path.open("r", encoding="utf-8") as source_file:
            first_line = source_file.readline()

        if not first_line.strip():
            raise BronzeStreamError("Input event stream is empty.")

        return StreamEvent.from_json(first_line.strip())

    except BronzeStreamError:
        raise
    except (OSError, ValueError) as exc:
        raise BronzeStreamError(
            f"Could not read the first streaming event: {exc}"
        ) from exc


def _load_manifest(path: Path) -> dict[str, Any] | None:
    """Load the Bronze streaming checkpoint manifest."""
    if not path.exists():
        return None

    try:
        manifest = json.loads(path.read_text(encoding="utf-8"))

    except (OSError, json.JSONDecodeError) as exc:
        raise BronzeStreamError(
            f"Could not read Bronze streaming manifest: {exc}"
        ) from exc

    required_fields = {
        "version",
        "source_path",
        "source_file",
        "source_sha256",
        "first_event_id",
        "run_id",
        "next_line_number",
        "processed_count",
        "records",
    }

    if (
        not isinstance(manifest, dict)
        or not required_fields.issubset(manifest)
        or manifest["version"] != 1
        or not isinstance(manifest["records"], list)
        or not isinstance(manifest["next_line_number"], int)
        or not isinstance(manifest["processed_count"], int)
    ):
        raise BronzeStreamError("Bronze streaming manifest has an invalid structure.")

    return manifest


def _save_manifest_atomic(
    path: Path,
    manifest: dict[str, Any],
) -> None:
    """Save the checkpoint manifest atomically."""
    path.parent.mkdir(parents=True, exist_ok=True)
    temporary_path: Path | None = None

    try:
        with tempfile.NamedTemporaryFile(
            mode="w",
            encoding="utf-8",
            dir=path.parent,
            prefix=f".{path.name}.",
            suffix=".tmp",
            delete=False,
        ) as temporary_file:
            temporary_path = Path(temporary_file.name)

            json.dump(
                manifest,
                temporary_file,
                indent=2,
                ensure_ascii=False,
            )
            temporary_file.write("\n")

        os.replace(temporary_path, path)
        temporary_path = None

    except OSError as exc:
        raise BronzeStreamError(
            f"Could not save Bronze streaming checkpoint: {exc}"
        ) from exc

    finally:
        if temporary_path is not None:
            temporary_path.unlink(missing_ok=True)


def _write_parquet_atomic(
    table: pa.Table,
    output_path: Path,
) -> None:
    """Write a Parquet file using an atomic replacement."""
    output_path.parent.mkdir(parents=True, exist_ok=True)
    temporary_path: Path | None = None

    try:
        with tempfile.NamedTemporaryFile(
            dir=output_path.parent,
            prefix=f".{output_path.stem}.",
            suffix=".tmp",
            delete=False,
        ) as temporary_file:
            temporary_path = Path(temporary_file.name)

        pq.write_table(
            table,
            temporary_path,
            compression="snappy",
        )

        os.replace(temporary_path, output_path)
        temporary_path = None

    except (OSError, pa.ArrowException) as exc:
        raise BronzeStreamError(f"Could not write Bronze Parquet file: {exc}") from exc

    finally:
        if temporary_path is not None:
            temporary_path.unlink(missing_ok=True)


def _build_bronze_row(
    event: StreamEvent,
    source_file: str,
    source_sha256: str,
    run_id: str,
    ingested_at: str,
    line_number: int,
) -> dict[str, Any]:
    """Convert a validated event into an enriched Bronze row."""
    return {
        "event_id": event.event_id,
        "event_type": event.event_type,
        "entity_type": event.entity_type,
        "entity_id": event.entity_id,
        "event_timestamp": event.event_timestamp.isoformat(),
        "source": event.source,
        "payload_json": json.dumps(
            event.payload,
            sort_keys=True,
            separators=(",", ":"),
            ensure_ascii=False,
        ),
        "_source_file": source_file,
        "_source_sha256": source_sha256,
        "_ingestion_run_id": run_id,
        "_ingested_at_utc": ingested_at,
        "_record_source": "streaming",
        "_source_line_number": line_number,
    }


def _commit_batch(
    rows: list[dict[str, Any]],
    start_line: int,
    end_line: int,
    output_root: Path,
    manifest_path: Path,
    manifest: dict[str, Any],
) -> dict[str, Any]:
    """Write one Parquet batch and atomically advance the checkpoint."""
    dataset = "delivery_events"

    filename = f"part-{start_line:09d}-{end_line:09d}.parquet"
    relative_path = Path(dataset) / filename
    output_path = output_root / relative_path

    try:
        table = pa.Table.from_pylist(rows)
        _write_parquet_atomic(table, output_path)

        parquet_sha256 = _calculate_sha256(output_path)

        record = {
            "dataset": dataset,
            "start_line": start_line,
            "end_line": end_line,
            "row_count": table.num_rows,
            "column_count": table.num_columns,
            "parquet_file": relative_path.as_posix(),
            "parquet_sha256": parquet_sha256,
            "processed_at_utc": datetime.now(UTC).isoformat(),
        }

        updated_manifest = {
            **manifest,
            "next_line_number": end_line + 1,
            "processed_count": manifest["processed_count"] + table.num_rows,
            "records": [*manifest["records"], record],
        }

        _save_manifest_atomic(manifest_path, updated_manifest)

        return updated_manifest

    except BronzeStreamError:
        raise
    except (OSError, ValueError, pa.ArrowException) as exc:
        raise BronzeStreamError(
            f"Could not commit streaming Bronze batch {start_line}-{end_line}: {exc}"
        ) from exc


def process_bronze_stream(
    input_path: Path,
    output_root: Path,
    manifest_path: Path,
    batch_size: int = 5000,
    max_events: int | None = None,
) -> dict[str, Any]:
    """Process JSONL events into resumable Bronze Parquet batches."""
    input_path = Path(input_path)
    output_root = Path(output_root)
    manifest_path = Path(manifest_path)

    if not input_path.is_file():
        raise BronzeStreamError(f"Input event stream does not exist: {input_path}")

    if batch_size <= 0:
        raise BronzeStreamError("batch_size must be greater than zero.")

    if max_events is not None and max_events <= 0:
        raise BronzeStreamError("max_events must be greater than zero.")

    first_event = _load_first_event(input_path)
    source_sha256 = _calculate_sha256(input_path)
    source_path = str(input_path.resolve())

    manifest = _load_manifest(manifest_path)

    if manifest is None:
        manifest = {
            "version": 1,
            "source_path": source_path,
            "source_file": input_path.name,
            "source_sha256": source_sha256,
            "first_event_id": first_event.event_id,
            "run_id": str(uuid.uuid4()),
            "next_line_number": 1,
            "processed_count": 0,
            "records": [],
        }

        _save_manifest_atomic(manifest_path, manifest)

    else:
        if manifest["source_path"] != source_path:
            raise BronzeStreamError("Checkpoint belongs to a different source file.")

        if manifest["source_sha256"] != source_sha256:
            raise BronzeStreamError(
                "Source stream checksum differs from the checkpoint. "
                "The input stream may have changed."
            )

        if manifest["first_event_id"] != first_event.event_id:
            raise BronzeStreamError("First event ID differs from the checkpoint.")

        if manifest["next_line_number"] < 1:
            raise BronzeStreamError("Checkpoint next_line_number must be at least 1.")

        if manifest["processed_count"] < 0:
            raise BronzeStreamError("Checkpoint processed_count cannot be negative.")

    next_line_number = manifest["next_line_number"]
    events_read = 0
    batches_written = 0
    batch: list[dict[str, Any]] = []
    batch_start_line: int | None = None

    try:
        with input_path.open("r", encoding="utf-8") as source_file:
            for line_number, line in enumerate(source_file, start=1):
                if line_number < next_line_number:
                    continue

                if max_events is not None and events_read >= max_events:
                    break

                if not line.strip():
                    raise BronzeStreamError(
                        f"Blank event record at line {line_number}."
                    )

                try:
                    event = StreamEvent.from_json(line.strip())
                except ValueError as exc:
                    raise BronzeStreamError(
                        f"Invalid event at line {line_number}: {exc}"
                    ) from exc

                if batch_start_line is None:
                    batch_start_line = line_number

                batch.append(
                    _build_bronze_row(
                        event=event,
                        source_file=input_path.name,
                        source_sha256=source_sha256,
                        run_id=manifest["run_id"],
                        ingested_at=datetime.now(UTC).isoformat(),
                        line_number=line_number,
                    )
                )
                events_read += 1

                if len(batch) >= batch_size:
                    manifest = _commit_batch(
                        rows=batch,
                        start_line=batch_start_line,
                        end_line=line_number,
                        output_root=output_root,
                        manifest_path=manifest_path,
                        manifest=manifest,
                    )
                    batches_written += 1
                    batch = []
                    batch_start_line = None

        if batch:
            manifest = _commit_batch(
                rows=batch,
                start_line=batch_start_line,
                end_line=line_number,
                output_root=output_root,
                manifest_path=manifest_path,
                manifest=manifest,
            )
            batches_written += 1

    except BronzeStreamError:
        raise
    except (OSError, UnicodeError) as exc:
        raise BronzeStreamError(f"Streaming Bronze processing failed: {exc}") from exc

    return {
        "input_file": str(input_path),
        "output_directory": str(output_root),
        "manifest_file": str(manifest_path),
        "events_read": events_read,
        "batches_written": batches_written,
        "total_processed_events": manifest["processed_count"],
        "next_line_number": manifest["next_line_number"],
        "parquet_files": len(manifest["records"]),
    }
