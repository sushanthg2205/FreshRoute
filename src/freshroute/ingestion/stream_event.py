"""Structured event model for FreshRoute streaming ingestion."""

import hashlib
import json
from datetime import UTC, datetime
from typing import Any

from pydantic import BaseModel, ConfigDict, Field, field_validator


class StreamEvent(BaseModel):
    """A validated event received from the FreshRoute event stream."""

    model_config = ConfigDict(extra="forbid", frozen=True)

    event_id: str = Field(min_length=1, max_length=100)
    event_type: str = Field(min_length=1, max_length=100)
    entity_type: str = Field(min_length=1, max_length=100)
    entity_id: str = Field(min_length=1, max_length=100)
    event_timestamp: datetime
    source: str = Field(default="freshroute-local", min_length=1)
    payload: dict[str, Any]

    @field_validator("event_timestamp")
    @classmethod
    def normalize_timestamp(cls, value: datetime) -> datetime:
        """Require timezone-aware timestamps and normalize them to UTC."""
        if value.tzinfo is None or value.utcoffset() is None:
            raise ValueError("event_timestamp must include a timezone")

        return value.astimezone(UTC)

    def to_json(self) -> str:
        """Serialize the event into JSON."""
        return self.model_dump_json()

    @classmethod
    def from_json(cls, value: str) -> "StreamEvent":
        """Deserialize and validate an event from JSON."""
        return cls.model_validate_json(value)

    @classmethod
    def create(
        cls,
        event_type: str,
        entity_type: str,
        entity_id: str,
        payload: dict[str, Any],
        source: str = "freshroute-local",
        event_timestamp: datetime | None = None,
    ) -> "StreamEvent":
        """Create an event with a deterministic content-based identifier."""
        timestamp = event_timestamp or datetime.now(UTC)

        identity = {
            "event_type": event_type,
            "entity_type": entity_type,
            "entity_id": entity_id,
            "event_timestamp": timestamp.isoformat(),
            "payload": payload,
        }

        canonical = json.dumps(
            identity,
            sort_keys=True,
            separators=(",", ":"),
            default=str,
        )

        event_id = hashlib.sha256(canonical.encode("utf-8")).hexdigest()

        return cls(
            event_id=event_id,
            event_type=event_type,
            entity_type=entity_type,
            entity_id=entity_id,
            event_timestamp=timestamp,
            source=source,
            payload=payload,
        )
