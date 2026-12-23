"""Validate FreshRoute source data keys and business rules."""

import sys
from pathlib import Path

import pandas as pd

PROJECT_ROOT = Path(__file__).resolve().parents[1]
if str(PROJECT_ROOT) not in sys.path:
    sys.path.insert(0, str(PROJECT_ROOT))

from config.settings import RAW_DATA_DIR  # noqa: E402


def load_dataset(name):
    path = RAW_DATA_DIR / f"{name}.csv"
    if not path.exists():
        raise FileNotFoundError(f"Missing dataset: {path}")
    return pd.read_csv(path)


def main():
    print("\nFreshRoute source data integrity validation")
    print("=" * 60)

    datasets = {
        name: load_dataset(name)
        for name in [
            "customers",
            "stores",
            "products",
            "delivery_partners",
            "orders",
            "order_items",
            "payments",
            "inventory",
            "delivery_events",
            "refunds",
        ]
    }

    errors = []

    primary_keys = {
        "customers": "customer_id",
        "stores": "store_id",
        "products": "product_id",
        "delivery_partners": "partner_id",
        "orders": "order_id",
        "order_items": "order_item_id",
        "payments": "payment_id",
        "inventory": "inventory_id",
        "delivery_events": "event_id",
        "refunds": "refund_id",
    }

    print("\n1. Dataset row counts")
    for name, frame in datasets.items():
        print(f"{name:22s}: {len(frame):>10,}")

    print("\n2. Primary-key checks")
    for name, key in primary_keys.items():
        frame = datasets[name]
        duplicates = int(frame[key].duplicated().sum())
        nulls = int(frame[key].isna().sum())

        print(f"{name:22s}: duplicates={duplicates:>5}, nulls={nulls:>5}")

        if duplicates or nulls:
            errors.append(f"{name}.{key}: {duplicates} duplicates, {nulls} nulls")

    print("\n3. Foreign-key checks")

    foreign_keys = [
        ("orders", "customer_id", "customers", "customer_id"),
        ("orders", "store_id", "stores", "store_id"),
        ("orders", "partner_id", "delivery_partners", "partner_id"),
        ("order_items", "order_id", "orders", "order_id"),
        ("order_items", "product_id", "products", "product_id"),
        ("payments", "order_id", "orders", "order_id"),
        ("inventory", "store_id", "stores", "store_id"),
        ("inventory", "product_id", "products", "product_id"),
        ("delivery_events", "order_id", "orders", "order_id"),
        ("delivery_events", "partner_id", "delivery_partners", "partner_id"),
        ("refunds", "order_id", "orders", "order_id"),
    ]

    for child_name, child_key, parent_name, parent_key in foreign_keys:
        child = datasets[child_name]
        parent = datasets[parent_name]

        values = child[child_key].dropna()
        invalid = int((~values.isin(parent[parent_key])).sum())

        print(f"{child_name}.{child_key:18s} -> {parent_name}: invalid={invalid}")

        if invalid:
            errors.append(f"{child_name}.{child_key}: {invalid} invalid references")

    print("\n4. Business-rule checks")

    orders = datasets["orders"]
    items = datasets["order_items"]
    payments = datasets["payments"]
    inventory = datasets["inventory"]
    events = datasets["delivery_events"]
    refunds = datasets["refunds"]

    # Order total must equal subtotal + delivery fee - discount.
    calculated_total = (
        orders["subtotal"] + orders["delivery_fee"] - orders["discount_amount"]
    ).round(2)

    invalid_totals = int(
        ((calculated_total - orders["total_amount"]).abs() > 0.01).sum()
    )

    print(f"Invalid order totals: {invalid_totals}")

    if invalid_totals:
        errors.append(f"{invalid_totals} invalid order totals")

    # Order-item totals must add up to order subtotal.
    item_totals = items.groupby("order_id")["line_total"].sum().round(2)

    order_subtotals = orders.set_index("order_id")["subtotal"]
    compared = order_subtotals.loc[item_totals.index]

    invalid_subtotals = int(((item_totals - compared).abs() > 0.01).sum())

    print(f"Order-item subtotal mismatches: {invalid_subtotals}")

    if invalid_subtotals:
        errors.append(f"{invalid_subtotals} order-item subtotal mismatches")

    # Each payment amount must match its order total.
    payment_check = payments.merge(
        orders[["order_id", "total_amount"]],
        on="order_id",
        how="left",
    )

    invalid_payments = int(
        ((payment_check["amount"] - payment_check["total_amount"]).abs() > 0.01).sum()
    )

    print(f"Payment amount mismatches: {invalid_payments}")

    if invalid_payments:
        errors.append(f"{invalid_payments} payment amount mismatches")

    # Store-product inventory combinations must be unique.
    duplicate_inventory = int(
        inventory.duplicated(subset=["store_id", "product_id"]).sum()
    )

    print(f"Duplicate store-product inventory pairs: {duplicate_inventory}")

    if duplicate_inventory:
        errors.append(f"{duplicate_inventory} duplicate inventory combinations")

    # Refunds must be positive and cannot exceed the original order total.
    refund_check = refunds.merge(
        orders[["order_id", "total_amount"]],
        on="order_id",
        how="left",
    )

    invalid_refunds = int(
        (
            (refund_check["refund_amount"] <= 0)
            | (refund_check["refund_amount"] > refund_check["total_amount"])
        ).sum()
    )

    print(f"Invalid refund amounts: {invalid_refunds}")

    if invalid_refunds:
        errors.append(f"{invalid_refunds} invalid refund amounts")

    # Delivery events with partners must reference valid partners.
    null_partner_events = int(events["partner_id"].isna().sum())
    print(f"Delivery events without partner: {null_partner_events}")

    # Null partners are allowed for cancelled orders.
    # Non-null partner references were checked above.

    print("\n5. Validation result")
    print("=" * 60)

    if errors:
        print("VALIDATION FAILED")
        for error in errors:
            print(f" - {error}")
        raise SystemExit(1)

    print("ALL SOURCE DATA CHECKS PASSED")
    print("Primary keys: valid")
    print("Foreign keys: valid")
    print("Order calculations: valid")
    print("Order-item totals: valid")
    print("Payment amounts: valid")
    print("Inventory combinations: unique")
    print("Refund amounts: valid")


if __name__ == "__main__":
    main()
