"""Clean and validate individual FreshRoute Bronze datasets."""

from datetime import UTC, datetime

import pandas as pd

from freshroute.silver.rules import (
    ALLOWED_VALUES,
    LINEAGE_COLUMNS,
    NON_NEGATIVE_NUMERIC_COLUMNS,
    NULLABLE_COLUMNS,
    POSITIVE_NUMERIC_COLUMNS,
    PRIMARY_KEYS,
    REQUIRED_COLUMNS,
    TIMESTAMP_COLUMNS,
)


class SilverTransformationError(Exception):
    """Raised when Silver transformation cannot be completed."""


def _add_reason(reasons, mask, message):
    """Append a validation message to every row matching a mask."""
    for index in reasons.index[mask]:
        reasons.at[index].append(message)


def _standardize_frame(frame):
    """Trim strings and convert blank strings to null values."""
    result = frame.copy()

    for column in result.columns:
        if pd.api.types.is_object_dtype(result[column]):
            result[column] = result[column].map(
                lambda value: value.strip() if isinstance(value, str) else value
            )

            result[column] = result[column].replace("", pd.NA)

    # Identifiers must remain strings, not numeric measures.
    for column in ("phone", "postal_code"):
        if column in result.columns:
            result[column] = result[column].astype("string")

    return result


def _validate_columns(dataset, frame):
    """Ensure that all required source columns are available."""
    required = REQUIRED_COLUMNS[dataset]
    missing = sorted(required.difference(frame.columns))

    if missing:
        raise SilverTransformationError(
            f"{dataset}: missing required columns: {missing}"
        )


def clean_and_validate_frame(dataset, frame):
    """Return standardized valid and quarantined records for one dataset."""
    if dataset not in PRIMARY_KEYS:
        raise SilverTransformationError(f"Unsupported FreshRoute dataset: {dataset}")

    if not isinstance(frame, pd.DataFrame):
        raise SilverTransformationError("Input must be a pandas DataFrame.")

    _validate_columns(dataset, frame)

    result = _standardize_frame(frame)

    reasons = pd.Series(
        [[] for _ in range(len(result))],
        index=result.index,
        dtype=object,
    )

    # Required field validation.
    nullable_columns = NULLABLE_COLUMNS.get(dataset, set())

    for column in REQUIRED_COLUMNS[dataset]:
        if column in nullable_columns:
            continue

        _add_reason(
            reasons,
            result[column].isna(),
            f"required_field_missing:{column}",
        )

    # Primary-key validation.
    primary_key = PRIMARY_KEYS[dataset]

    duplicate_mask = result[primary_key].duplicated(keep=False)

    _add_reason(
        reasons,
        duplicate_mask,
        f"duplicate_primary_key:{primary_key}",
    )

    # Categorical validation.
    for column, allowed_values in ALLOWED_VALUES.get(dataset, {}).items():
        invalid_mask = result[column].notna() & ~result[column].isin(allowed_values)

        _add_reason(
            reasons,
            invalid_mask,
            f"invalid_category:{column}",
        )

    # Timestamp normalization and validation.
    for column in TIMESTAMP_COLUMNS.get(dataset, []):
        original = result[column]
        parsed = pd.to_datetime(original, errors="coerce", utc=True)

        invalid_mask = original.notna() & parsed.isna()

        _add_reason(
            reasons,
            invalid_mask,
            f"invalid_timestamp:{column}",
        )

        result[column] = parsed

    # Positive numeric validation.
    for column in POSITIVE_NUMERIC_COLUMNS.get(dataset, []):
        original = result[column]
        converted = pd.to_numeric(original, errors="coerce")

        invalid_format = original.notna() & converted.isna()

        _add_reason(
            reasons,
            invalid_format,
            f"invalid_numeric:{column}",
        )

        _add_reason(
            reasons,
            converted.notna() & (converted <= 0),
            f"must_be_positive:{column}",
        )

        result[column] = converted

    # Non-negative numeric validation.
    for column in NON_NEGATIVE_NUMERIC_COLUMNS.get(dataset, []):
        original = result[column]
        converted = pd.to_numeric(original, errors="coerce")

        invalid_format = original.notna() & converted.isna()

        _add_reason(
            reasons,
            invalid_format,
            f"invalid_numeric:{column}",
        )

        _add_reason(
            reasons,
            converted.notna() & (converted < 0),
            f"must_be_non_negative:{column}",
        )

        result[column] = converted

    # Attach quarantine information without changing valid records.
    invalid_mask = reasons.map(bool)

    valid = result.loc[~invalid_mask].copy()
    quarantine = result.loc[invalid_mask].copy()

    if not quarantine.empty:
        quarantine["_source_dataset"] = dataset
        quarantine["_rejection_reasons"] = reasons.loc[invalid_mask].map(
            lambda items: "|".join(items)
        )

        quarantine["_quarantined_at_utc"] = datetime.now(UTC).isoformat()

    # Verify Bronze lineage was retained.
    missing_lineage = LINEAGE_COLUMNS.difference(result.columns)

    if missing_lineage:
        raise SilverTransformationError(
            f"{dataset}: missing Bronze lineage columns: {sorted(missing_lineage)}"
        )

    return valid.reset_index(drop=True), quarantine.reset_index(drop=True)
