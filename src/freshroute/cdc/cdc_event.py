"""Validated event model for FreshRoute Change Data Capture (CDC)."""

from datetime import UTC, datetime
from typing import Any, Literal

from pydantic import (
    BaseModel,
    ConfigDict,
    ValidationError,
    field_validator,
    model_validator,
)


class CDCEventError(ValueError):
    """Raised when a CDC event cannot be validated or decoded."""


class CDCEvent(BaseModel):
    """Represent one INSERT, UPDATE, or DELETE event."""

    model_config = ConfigDict(frozen=True, extra="forbid")

    event_id: str
    operation: Literal["INSERT", "UPDATE", "DELETE"]
    entity_type: str
    entity_id: str
    event_timestamp: datetime
    source: str
    payload: dict[str, Any]

    @field_validator("event_id", "entity_type", "entity_id", "source")
    @classmethod
    def validate_required_text(cls, value: str) -> str:
        cleaned = value.strip()
        if not cleaned:
            raise ValueError("This field must not be empty.")
        return cleaned

    @field_validator("operation", mode="before")
    @classmethod
    def normalize_operation(cls, value: Any) -> Any:
        if isinstance(value, str):
            return value.strip().upper()
        return value

    @field_validator("event_timestamp")
    @classmethod
    def normalize_event_timestamp(cls, value: datetime) -> datetime:
        if value.tzinfo is None or value.utcoffset() is None:
            raise ValueError("event_timestamp must include a timezone.")
        return value.astimezone(UTC)

    @model_validator(mode="after")
    def validate_payload(self) -> "CDCEvent":
        if self.operation in {"INSERT", "UPDATE"} and not self.payload:
            raise ValueError(
                f"{self.operation} events must contain a non-empty payload."
            )
        return self

    def to_json(self) -> str:
        return self.model_dump_json()

    @classmethod
    def from_json(cls, value: str) -> "CDCEvent":
        if not isinstance(value, str) or not value.strip():
            raise CDCEventError("CDC event JSON must be a non-empty string.")

        try:
            return cls.model_validate_json(value)
        except (ValidationError, ValueError) as exc:
            raise CDCEventError(f"Invalid CDC event JSON: {exc}") from exc
