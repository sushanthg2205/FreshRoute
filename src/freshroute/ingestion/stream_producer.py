"""Produce JSONL streaming events from FreshRoute delivery event data."""

import csv
import os
import tempfile
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

from freshroute.ingestion.stream_event import StreamEvent

REQUIRED_COLUMNS = {
    "event_id",
    "order_id",
    "event_type",
    "event_timestamp",
    "partner_id",
    "event_city",
    "event_source",
}


class StreamProducerError(RuntimeError):
    """Raised when source delivery events cannot be produced."""


def produce_delivery_events(
    input_path: Path,
    output_path: Path,
    limit: int | None = None,
) -> dict[str, Any]:
    """Convert delivery event CSV rows into validated JSONL events."""
    input_path = Path(input_path)
    output_path = Path(output_path)

    if not input_path.is_file():
        raise StreamProducerError(f"Input CSV file does not exist: {input_path}")

    if limit is not None and limit <= 0:
        raise StreamProducerError("limit must be greater than zero")

    output_path.parent.mkdir(parents=True, exist_ok=True)

    temporary_path: Path | None = None
    seen_event_ids: set[str] = set()
    events_written = 0

    try:
        with input_path.open(
            "r",
            encoding="utf-8-sig",
            newline="",
        ) as source_file:
            reader = csv.DictReader(source_file)

            if reader.fieldnames is None:
                raise StreamProducerError("Input CSV has no header")

            missing_columns = REQUIRED_COLUMNS.difference(reader.fieldnames)
            if missing_columns:
                missing = ", ".join(sorted(missing_columns))
                raise StreamProducerError(
                    f"Input CSV is missing required columns: {missing}"
                )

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

                for row_number, row in enumerate(reader, start=2):
                    if limit is not None and events_written >= limit:
                        break

                    event_id = (row.get("event_id") or "").strip()
                    order_id = (row.get("order_id") or "").strip()
                    event_type = (row.get("event_type") or "").strip()
                    timestamp_text = (row.get("event_timestamp") or "").strip()

                    if not event_id or not order_id or not event_type:
                        raise StreamProducerError(
                            f"Missing required event value at CSV row {row_number}"
                        )

                    if not timestamp_text:
                        raise StreamProducerError(
                            f"Missing event timestamp at CSV row {row_number}"
                        )

                    if event_id in seen_event_ids:
                        raise StreamProducerError(
                            f"Duplicate event_id '{event_id}' at CSV row {row_number}"
                        )

                    try:
                        timestamp = datetime.fromisoformat(timestamp_text)
                    except ValueError as exc:
                        raise StreamProducerError(
                            f"Invalid timestamp at CSV row {row_number}: "
                            f"{timestamp_text}"
                        ) from exc

                    # The generated source CSV has naive timestamps.
                    # This local pipeline explicitly interprets them as UTC.
                    if timestamp.tzinfo is None:
                        timestamp = timestamp.replace(tzinfo=UTC)

                    source_name = (
                        row.get("event_source") or "unknown"
                    ).strip() or "unknown"

                    payload = {
                        "partner_id": ((row.get("partner_id") or "").strip() or None),
                        "event_city": ((row.get("event_city") or "").strip() or None),
                        "event_source": source_name,
                    }

                    event = StreamEvent(
                        event_id=event_id,
                        event_type=event_type,
                        entity_type="ORDER",
                        entity_id=order_id,
                        event_timestamp=timestamp,
                        source=source_name,
                        payload=payload,
                    )

                    temporary_file.write(event.to_json())
                    temporary_file.write("\n")

                    seen_event_ids.add(event_id)
                    events_written += 1

        if events_written == 0:
            raise StreamProducerError("Input CSV contains no delivery events")

        os.replace(temporary_path, output_path)
        temporary_path = None

    except StreamProducerError:
        raise
    except (OSError, csv.Error) as exc:
        raise StreamProducerError(f"Could not produce streaming events: {exc}") from exc
    finally:
        if temporary_path is not None:
            temporary_path.unlink(missing_ok=True)

    return {
        "input_file": str(input_path),
        "output_file": str(output_path),
        "events_written": events_written,
        "timestamp_assumption": "Naive source timestamps interpreted as UTC",
    }
