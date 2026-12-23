"""Consume FreshRoute JSONL events with transactional SQLite checkpoints."""

import json
import sqlite3
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

from freshroute.ingestion.stream_event import StreamEvent


class StreamConsumerError(RuntimeError):
    """Raised when streaming event consumption fails."""


def _connect(database_path: Path) -> sqlite3.Connection:
    """Open the SQLite database and initialize its tables."""
    database_path.parent.mkdir(parents=True, exist_ok=True)

    connection = sqlite3.connect(database_path, timeout=30)
    connection.row_factory = sqlite3.Row

    connection.execute(
        """
        CREATE TABLE IF NOT EXISTS processed_events (
            event_id TEXT PRIMARY KEY,
            event_type TEXT NOT NULL,
            entity_type TEXT NOT NULL,
            entity_id TEXT NOT NULL,
            event_timestamp TEXT NOT NULL,
            source TEXT NOT NULL,
            event_json TEXT NOT NULL,
            processed_at_utc TEXT NOT NULL
        )
        """
    )

    connection.execute(
        """
        CREATE TABLE IF NOT EXISTS stream_checkpoints (
            checkpoint_id INTEGER PRIMARY KEY CHECK (checkpoint_id = 1),
            source_path TEXT NOT NULL,
            first_event_id TEXT NOT NULL,
            next_line_number INTEGER NOT NULL,
            last_event_id TEXT,
            processed_count INTEGER NOT NULL
        )
        """
    )

    connection.commit()
    return connection


def _load_first_event(input_path: Path) -> StreamEvent:
    """Read and validate the first event to identify the source stream."""
    try:
        with input_path.open("r", encoding="utf-8") as stream_file:
            first_line = stream_file.readline()

        if not first_line:
            raise StreamConsumerError("Input event stream is empty")

        return StreamEvent.from_json(first_line.strip())

    except StreamConsumerError:
        raise
    except (OSError, ValueError) as exc:
        raise StreamConsumerError(
            f"Could not read the first stream event: {exc}"
        ) from exc


def _initialize_or_validate_checkpoint(
    connection: sqlite3.Connection,
    input_path: Path,
    first_event_id: str,
) -> sqlite3.Row:
    """Initialize a checkpoint or verify that it belongs to this stream."""
    source_path = str(input_path.resolve())

    checkpoint = connection.execute(
        "SELECT * FROM stream_checkpoints WHERE checkpoint_id = 1"
    ).fetchone()

    if checkpoint is None:
        with connection:
            connection.execute(
                """
                INSERT INTO stream_checkpoints (
                    checkpoint_id,
                    source_path,
                    first_event_id,
                    next_line_number,
                    last_event_id,
                    processed_count
                )
                VALUES (1, ?, ?, 1, NULL, 0)
                """,
                (source_path, first_event_id),
            )

        checkpoint = connection.execute(
            "SELECT * FROM stream_checkpoints WHERE checkpoint_id = 1"
        ).fetchone()

    if checkpoint["source_path"] != source_path:
        raise StreamConsumerError(
            "Checkpoint belongs to a different input file. "
            "Use a separate SQLite database for another stream."
        )

    if checkpoint["first_event_id"] != first_event_id:
        raise StreamConsumerError(
            "The first event ID does not match the checkpoint source. "
            "The input stream may have been replaced."
        )

    return checkpoint


def consume_stream(
    input_path: Path,
    database_path: Path,
    batch_size: int = 100,
    max_events: int | None = None,
) -> dict[str, Any]:
    """Consume JSONL events and save progress transactionally."""
    input_path = Path(input_path)
    database_path = Path(database_path)

    if not input_path.is_file():
        raise StreamConsumerError(f"Input event stream does not exist: {input_path}")

    if batch_size <= 0:
        raise StreamConsumerError("batch_size must be greater than zero")

    if max_events is not None and max_events <= 0:
        raise StreamConsumerError("max_events must be greater than zero")

    first_event = _load_first_event(input_path)
    connection = _connect(database_path)

    events_read = 0
    events_inserted = 0
    batches_committed = 0

    try:
        checkpoint = _initialize_or_validate_checkpoint(
            connection,
            input_path,
            first_event.event_id,
        )

        next_line_number = checkpoint["next_line_number"]

        with input_path.open("r", encoding="utf-8") as stream_file:
            batch: list[tuple[int, StreamEvent]] = []

            for line_number, line in enumerate(stream_file, start=1):
                if line_number < next_line_number:
                    continue

                if max_events is not None and events_read >= max_events:
                    break

                if not line.strip():
                    raise StreamConsumerError(
                        f"Blank event record at line {line_number}"
                    )

                try:
                    event = StreamEvent.from_json(line.strip())
                except (ValueError, json.JSONDecodeError) as exc:
                    raise StreamConsumerError(
                        f"Invalid event at line {line_number}: {exc}"
                    ) from exc

                batch.append((line_number, event))
                events_read += 1

                if len(batch) >= batch_size:
                    inserted = _commit_batch(connection, batch)
                    events_inserted += inserted
                    batches_committed += 1
                    batch = []

            if batch:
                inserted = _commit_batch(connection, batch)
                events_inserted += inserted
                batches_committed += 1

        final_checkpoint = connection.execute(
            "SELECT * FROM stream_checkpoints WHERE checkpoint_id = 1"
        ).fetchone()

        return {
            "input_file": str(input_path),
            "database_file": str(database_path),
            "events_read": events_read,
            "events_inserted": events_inserted,
            "batches_committed": batches_committed,
            "next_line_number": final_checkpoint["next_line_number"],
            "last_event_id": final_checkpoint["last_event_id"],
            "total_processed_events": final_checkpoint["processed_count"],
        }

    except StreamConsumerError:
        raise
    except (OSError, sqlite3.Error) as exc:
        raise StreamConsumerError(f"Streaming consumption failed: {exc}") from exc
    finally:
        connection.close()


def _commit_batch(
    connection: sqlite3.Connection,
    batch: list[tuple[int, StreamEvent]],
) -> int:
    """Atomically save a batch of events and advance its checkpoint."""
    inserted_count = 0
    last_line_number, last_event = batch[-1]

    try:
        with connection:
            for _, event in batch:
                cursor = connection.execute(
                    """
                    INSERT OR IGNORE INTO processed_events (
                        event_id,
                        event_type,
                        entity_type,
                        entity_id,
                        event_timestamp,
                        source,
                        event_json,
                        processed_at_utc
                    )
                    VALUES (?, ?, ?, ?, ?, ?, ?, ?)
                    """,
                    (
                        event.event_id,
                        event.event_type,
                        event.entity_type,
                        event.entity_id,
                        event.event_timestamp.isoformat(),
                        event.source,
                        event.to_json(),
                        datetime.now(UTC).isoformat(),
                    ),
                )
                inserted_count += cursor.rowcount

            connection.execute(
                """
                UPDATE stream_checkpoints
                SET next_line_number = ?,
                    last_event_id = ?,
                    processed_count = processed_count + ?
                WHERE checkpoint_id = 1
                """,
                (
                    last_line_number + 1,
                    last_event.event_id,
                    inserted_count,
                ),
            )

    except sqlite3.Error as exc:
        raise StreamConsumerError(f"Could not commit streaming batch: {exc}") from exc

    return inserted_count


def get_consumer_status(database_path: Path) -> dict[str, Any]:
    """Return the current streaming checkpoint and sink statistics."""
    database_path = Path(database_path)

    if not database_path.is_file():
        raise StreamConsumerError(f"Consumer database does not exist: {database_path}")

    connection = sqlite3.connect(database_path)
    connection.row_factory = sqlite3.Row

    try:
        checkpoint = connection.execute(
            "SELECT * FROM stream_checkpoints WHERE checkpoint_id = 1"
        ).fetchone()

        event_count = connection.execute(
            "SELECT COUNT(*) FROM processed_events"
        ).fetchone()[0]

        if checkpoint is None:
            raise StreamConsumerError("No streaming checkpoint exists")

        return {
            "source_path": checkpoint["source_path"],
            "next_line_number": checkpoint["next_line_number"],
            "last_event_id": checkpoint["last_event_id"],
            "checkpoint_processed_count": checkpoint["processed_count"],
            "stored_event_count": event_count,
        }

    except sqlite3.Error as exc:
        raise StreamConsumerError(f"Could not read consumer status: {exc}") from exc
    finally:
        connection.close()
