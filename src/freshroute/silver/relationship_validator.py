"""Validate FreshRoute Silver cross-dataset relationships and business rules."""

from datetime import UTC, datetime

import pandas as pd

from freshroute.silver.rules import FOREIGN_KEYS, PROCESSING_ORDER


class SilverRelationshipError(Exception):
    """Raised when cross-dataset validation cannot be completed."""


def _append_reasons(reasons, mask, message):
    """Append a validation reason to matching records."""
    for index in reasons.index[mask]:
        reasons.at[index].append(message)


def _quarantine_rows(frame, reasons, dataset):
    """Split a frame into valid and quarantined records."""
    invalid_mask = reasons.map(bool)

    valid = frame.loc[~invalid_mask].copy()
    quarantine = frame.loc[invalid_mask].copy()

    if not quarantine.empty:
        quarantine["_source_dataset"] = dataset
        quarantine["_rejection_reasons"] = reasons.loc[invalid_mask].map(
            lambda values: "|".join(values)
        )
        quarantine["_quarantined_at_utc"] = datetime.now(UTC).isoformat()

    return valid.reset_index(drop=True), quarantine.reset_index(drop=True)


def _validate_foreign_keys(dataset, frame, accepted_frames):
    """Validate foreign keys against already accepted parent records."""
    reasons = pd.Series(
        [[] for _ in range(len(frame))],
        index=frame.index,
        dtype=object,
    )

    for child_column, parent_dataset, parent_column, nullable in FOREIGN_KEYS.get(
        dataset, []
    ):
        parent_frame = accepted_frames[parent_dataset]
        parent_values = set(parent_frame[parent_column].dropna())

        values = frame[child_column]
        missing = values.isna()

        invalid = values.notna() & ~values.isin(parent_values)

        if not nullable:
            invalid |= missing

        _append_reasons(
            reasons,
            invalid,
            f"invalid_foreign_key:{child_column}->{parent_dataset}.{parent_column}",
        )

    return _quarantine_rows(frame, reasons, dataset)


def _validate_order_totals(frame):
    """Validate order financial calculations."""
    result = frame.copy()

    calculated = (
        result["subtotal"] + result["delivery_fee"] - result["discount_amount"]
    ).round(2)

    invalid = (calculated - result["total_amount"]).abs() > 0.01

    reasons = pd.Series(
        [[] for _ in range(len(result))],
        index=result.index,
        dtype=object,
    )

    _append_reasons(reasons, invalid, "invalid_order_total")

    return _quarantine_rows(result, reasons, "orders")


def _validate_order_item_totals(items, orders):
    """Validate that order-item totals match each order subtotal."""
    result = items.copy()

    totals = result.groupby("order_id", dropna=False)["line_total"].sum().round(2)

    subtotals = orders.set_index("order_id")["subtotal"]

    compared = totals.index.intersection(subtotals.index)

    mismatched_orders = set(
        totals.loc[compared][
            (totals.loc[compared] - subtotals.loc[compared]).abs() > 0.01
        ].index
    )

    invalid = result["order_id"].isin(mismatched_orders)

    reasons = pd.Series(
        [[] for _ in range(len(result))],
        index=result.index,
        dtype=object,
    )

    _append_reasons(
        reasons,
        invalid,
        "order_item_subtotal_mismatch",
    )

    return _quarantine_rows(result, reasons, "order_items")


def _validate_payment_amounts(payments, orders):
    """Validate payment amounts against their associated order totals."""
    result = payments.copy()

    order_totals = orders.set_index("order_id")["total_amount"]

    expected = result["order_id"].map(order_totals)

    invalid = expected.isna() | ((result["amount"] - expected).abs() > 0.01)

    reasons = pd.Series(
        [[] for _ in range(len(result))],
        index=result.index,
        dtype=object,
    )

    _append_reasons(reasons, invalid, "payment_amount_mismatch")

    return _quarantine_rows(result, reasons, "payments")


def _validate_inventory_uniqueness(frame):
    """Reject duplicate store-product combinations."""
    result = frame.copy()

    invalid = result.duplicated(
        subset=["store_id", "product_id"],
        keep=False,
    )

    reasons = pd.Series(
        [[] for _ in range(len(result))],
        index=result.index,
        dtype=object,
    )

    _append_reasons(
        reasons,
        invalid,
        "duplicate_store_product_inventory",
    )

    return _quarantine_rows(result, reasons, "inventory")


def _validate_refund_amounts(refunds, orders):
    """Validate refund amounts against their original order totals."""
    result = refunds.copy()

    order_totals = orders.set_index("order_id")["total_amount"]
    expected = result["order_id"].map(order_totals)

    invalid = (
        expected.isna()
        | (result["refund_amount"] <= 0)
        | (result["refund_amount"] > expected)
    )

    reasons = pd.Series(
        [[] for _ in range(len(result))],
        index=result.index,
        dtype=object,
    )

    _append_reasons(reasons, invalid, "invalid_refund_amount")

    return _quarantine_rows(result, reasons, "refunds")


def validate_relationships(clean_frames):
    """Validate all datasets in dependency order.

    Args:
        clean_frames: Dictionary of individually cleaned DataFrames.

    Returns:
        Tuple containing accepted and quarantined DataFrame dictionaries.
    """
    missing = set(PROCESSING_ORDER).difference(clean_frames)

    if missing:
        raise SilverRelationshipError(f"Missing datasets: {sorted(missing)}")

    accepted = {}
    quarantined = {}

    for dataset in PROCESSING_ORDER:
        frame = clean_frames[dataset].copy()

        # Validate foreign keys against previously accepted parent datasets.
        valid, rejected = _validate_foreign_keys(
            dataset,
            frame,
            accepted,
        )

        if not rejected.empty:
            quarantined[dataset] = [rejected]

        # Apply dataset-specific cross-record business rules.
        if dataset == "orders":
            valid, business_rejected = _validate_order_totals(valid)
        elif dataset == "order_items":
            valid, business_rejected = _validate_order_item_totals(
                valid,
                accepted["orders"],
            )
        elif dataset == "payments":
            valid, business_rejected = _validate_payment_amounts(
                valid,
                accepted["orders"],
            )
        elif dataset == "inventory":
            valid, business_rejected = _validate_inventory_uniqueness(valid)
        elif dataset == "refunds":
            valid, business_rejected = _validate_refund_amounts(
                valid,
                accepted["orders"],
            )
        else:
            business_rejected = valid.iloc[0:0].copy()

        if not business_rejected.empty:
            quarantined.setdefault(dataset, []).append(business_rejected)

        accepted[dataset] = valid.reset_index(drop=True)

    combined_quarantine = {}

    for dataset, frames in quarantined.items():
        combined_quarantine[dataset] = pd.concat(
            frames,
            ignore_index=True,
        )

    return accepted, combined_quarantine
