"""Manage durable, dataset-specific incremental processing watermarks."""

import json
import tempfile
from datetime import UTC, datetime
from pathlib import Path
from typing import Any


class WatermarkError(Exception):
    """Raised when watermark state cannot be read or updated safely."""


def _parse_timestamp(value: str, label: str) -> datetime:
    """Parse a timezone-aware ISO timestamp and normalize it to UTC."""
    if not isinstance(value, str) or not value.strip():
        raise WatermarkError(f"{label} must be a non-empty ISO timestamp.")

    try:
        parsed = datetime.fromisoformat(value.replace("Z", "+00:00"))
    except ValueError as exc:
        raise WatermarkError(f"{label} is not a valid ISO timestamp.") from exc

    if parsed.tzinfo is None or parsed.utcoffset() is None:
        raise WatermarkError(f"{label} must include a timezone.")

    return parsed.astimezone(UTC)


def _serialize_timestamp(value: datetime) -> str:
    """Serialize a timestamp as a UTC ISO string."""
    if value.tzinfo is None or value.utcoffset() is None:
        raise WatermarkError("Watermark timestamps must be timezone-aware.")

    return value.astimezone(UTC).isoformat()


class WatermarkManager:
    """Persist and safely advance independent dataset watermarks."""

    def __init__(self, checkpoint_path: Path):
        self.checkpoint_path = Path(checkpoint_path)

    def _load(self) -> dict[str, Any]:
        if not self.checkpoint_path.exists():
            return {"version": 1, "watermarks": {}}

        try:
            state = json.loads(self.checkpoint_path.read_text(encoding="utf-8"))
        except (OSError, json.JSONDecodeError) as exc:
            raise WatermarkError(f"Unable to read watermark checkpoint: {exc}") from exc

        if (
            not isinstance(state, dict)
            or state.get("version") != 1
            or not isinstance(state.get("watermarks"), dict)
        ):
            raise WatermarkError("Watermark checkpoint has an invalid structure.")

        for dataset, entry in state["watermarks"].items():
            if not isinstance(dataset, str) or not dataset.strip():
                raise WatermarkError("Checkpoint contains an invalid dataset name.")

            if not isinstance(entry, dict):
                raise WatermarkError(f"Invalid watermark entry for dataset: {dataset}")

            _parse_timestamp(
                entry.get("timestamp"),
                f"{dataset} watermark",
            )

        return state

    def _save(self, state: dict[str, Any]) -> None:
        self.checkpoint_path.parent.mkdir(parents=True, exist_ok=True)
        temporary_path = None

        try:
            with tempfile.NamedTemporaryFile(
                mode="w",
                encoding="utf-8",
                newline="\n",
                dir=self.checkpoint_path.parent,
                suffix=".tmp",
                delete=False,
            ) as file:
                json.dump(state, file, indent=2)
                file.write("\n")
                temporary_path = Path(file.name)

            temporary_path.replace(self.checkpoint_path)
        except OSError as exc:
            raise WatermarkError(f"Unable to save watermark checkpoint: {exc}") from exc
        finally:
            if temporary_path and temporary_path.exists():
                temporary_path.unlink()

    def get_watermark(self, dataset: str) -> datetime | None:
        """Return the current UTC watermark, or None for a new dataset."""
        if not isinstance(dataset, str) or not dataset.strip():
            raise WatermarkError("Dataset name must be non-empty.")

        state = self._load()
        entry = state["watermarks"].get(dataset)

        if entry is None:
            return None

        return _parse_timestamp(
            entry["timestamp"],
            f"{dataset} watermark",
        )

    def advance(
        self,
        dataset: str,
        timestamp: datetime,
        expected_previous: datetime | None = None,
    ) -> datetime:
        """Advance a watermark without allowing it to move backwards."""
        if not isinstance(dataset, str) or not dataset.strip():
            raise WatermarkError("Dataset name must be non-empty.")

        if not isinstance(timestamp, datetime):
            raise WatermarkError("New watermark must be a datetime.")

        new_timestamp = _parse_timestamp(
            _serialize_timestamp(timestamp),
            "New watermark",
        )

        state = self._load()
        entry = state["watermarks"].get(dataset)

        current = None
        if entry is not None:
            current = _parse_timestamp(
                entry["timestamp"],
                f"{dataset} watermark",
            )

        if expected_previous is not None:
            expected = _parse_timestamp(
                _serialize_timestamp(expected_previous),
                "Expected previous watermark",
            )
            if current != expected:
                raise WatermarkError(
                    f"Watermark changed unexpectedly for dataset: {dataset}"
                )

        if current is not None and new_timestamp < current:
            raise WatermarkError(
                f"Watermark cannot move backwards for dataset: {dataset}"
            )

        state["watermarks"][dataset] = {
            "timestamp": _serialize_timestamp(new_timestamp),
            "updated_at_utc": _serialize_timestamp(datetime.now(UTC)),
        }

        self._save(state)
        return new_timestamp

    def get_all(self) -> dict[str, datetime]:
        """Return all dataset watermarks as UTC datetimes."""
        state = self._load()

        return {
            dataset: _parse_timestamp(
                entry["timestamp"],
                f"{dataset} watermark",
            )
            for dataset, entry in state["watermarks"].items()
        }
