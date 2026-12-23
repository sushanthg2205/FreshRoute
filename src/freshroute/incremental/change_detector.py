"""Identify new and recently changed records using dataset watermarks."""

from dataclasses import dataclass
from datetime import UTC, datetime, timedelta

import pandas as pd

TIMESTAMP_COLUMNS = {
    "customers": "updated_at",
    "stores": "opened_at",
    "products": "created_at",
    "delivery_partners": "joined_at",
    "orders": "updated_at",
    "order_items": "_ingested_at_utc",
    "payments": "payment_timestamp",
    "inventory": "last_updated",
    "delivery_events": "event_timestamp",
    "refunds": "requested_at",
}


class IncrementalDetectionError(ValueError):
    """Raised when incremental change detection cannot be performed."""


@dataclass(frozen=True)
class IncrementalBatch:
    """Result of detecting incremental records for one dataset."""

    dataset: str
    timestamp_column: str
    records: pd.DataFrame
    previous_watermark: datetime | None
    candidate_watermark: datetime | None
    input_count: int
    selected_count: int


class IncrementalChangeDetector:
    """Select records newer than a watermark, including an optional lookback."""

    def detect(
        self,
        dataset: str,
        dataframe: pd.DataFrame,
        watermark: datetime | None = None,
        lookback: timedelta = timedelta(0),
    ) -> IncrementalBatch:
        """Return records eligible for incremental processing.

        The detector does not update or persist the watermark. The caller
        must advance the watermark only after downstream processing succeeds.
        """
        if not isinstance(dataset, str) or not dataset.strip():
            raise IncrementalDetectionError("Dataset name must not be empty.")

        dataset = dataset.strip()

        if dataset not in TIMESTAMP_COLUMNS:
            raise IncrementalDetectionError(f"Unsupported dataset: {dataset}.")

        if not isinstance(dataframe, pd.DataFrame):
            raise IncrementalDetectionError("Input data must be a pandas DataFrame.")

        if not isinstance(lookback, timedelta) or lookback < timedelta(0):
            raise IncrementalDetectionError(
                "Lookback must be a non-negative timedelta."
            )

        if watermark is not None:
            if not isinstance(watermark, datetime):
                raise IncrementalDetectionError("Watermark must be a datetime or None.")
            if watermark.tzinfo is None or watermark.utcoffset() is None:
                raise IncrementalDetectionError("Watermark must be timezone-aware.")
            watermark = watermark.astimezone(UTC)

        timestamp_column = TIMESTAMP_COLUMNS[dataset]

        if timestamp_column not in dataframe.columns:
            raise IncrementalDetectionError(
                f"Dataset '{dataset}' is missing timestamp column '{timestamp_column}'."
            )

        parsed_timestamps = pd.to_datetime(
            dataframe[timestamp_column],
            utc=True,
            errors="coerce",
        )

        invalid_mask = parsed_timestamps.isna()

        if invalid_mask.any():
            raise IncrementalDetectionError(
                f"Dataset '{dataset}' contains "
                f"{int(invalid_mask.sum())} missing or invalid values "
                f"in timestamp column '{timestamp_column}'."
            )

        if watermark is None:
            selected_mask = pd.Series(
                True,
                index=dataframe.index,
                dtype=bool,
            )
        elif lookback == timedelta(0):
            selected_mask = parsed_timestamps > pd.Timestamp(watermark)
        else:
            lower_bound = pd.Timestamp(watermark - lookback)
            selected_mask = parsed_timestamps >= lower_bound

        selected_records = dataframe.loc[selected_mask].copy()

        candidate_watermark = watermark

        if watermark is None and not selected_records.empty:
            candidate_watermark = (
                parsed_timestamps.max().to_pydatetime().astimezone(UTC)
            )
        elif watermark is not None and not selected_records.empty:
            selected_max = (
                parsed_timestamps.loc[selected_mask]
                .max()
                .to_pydatetime()
                .astimezone(UTC)
            )
            candidate_watermark = max(watermark, selected_max)

        return IncrementalBatch(
            dataset=dataset,
            timestamp_column=timestamp_column,
            records=selected_records,
            previous_watermark=watermark,
            candidate_watermark=candidate_watermark,
            input_count=len(dataframe),
            selected_count=len(selected_records),
        )
