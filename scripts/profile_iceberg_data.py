"""Profile business values in FreshRoute Iceberg tables."""

from collections import Counter

from freshroute.iceberg.catalog import DEFAULT_NAMESPACE, get_catalog

PROFILE_COLUMNS = {
    "orders": [
        "order_status",
        "currency",
    ],
    "payments": [
        "payment_status",
        "payment_method",
        "currency",
    ],
    "delivery_events": [
        "event_type",
        "event_city",
        "event_source",
    ],
    "refunds": [
        "refund_status",
        "refund_reason",
        "currency",
    ],
    "products": [
        "category",
        "brand",
        "unit",
    ],
    "stores": [
        "city",
        "state",
        "store_type",
    ],
    "customers": [
        "customer_segment",
        "state",
        "is_active",
    ],
    "delivery_partners": [
        "vehicle_type",
        "employment_type",
        "is_active",
    ],
}


def print_distribution(table, column_name: str) -> None:
    """Print distinct values and their frequencies."""
    values = table[column_name].to_pylist()
    counts = Counter(str(value) if value is not None else "<NULL>" for value in values)

    print(f"\n  {column_name} ({len(counts)} distinct values)")

    for value, count in counts.most_common(20):
        print(f"    {value:<35} {count:>10,}")

    if len(counts) > 20:
        print(f"    ... and {len(counts) - 20} more values")


def main() -> None:
    """Profile business dimensions and timestamp ranges."""
    catalog = get_catalog()

    print()
    print("FreshRoute Iceberg Business Data Profile")
    print("=" * 85)

    for dataset, columns in PROFILE_COLUMNS.items():
        identifier = (DEFAULT_NAMESPACE, dataset)
        table = catalog.load_table(identifier).scan().to_arrow()

        print(f"\nTABLE: {dataset}")
        print("-" * 85)
        print(f"Rows: {table.num_rows:,}")

        for column_name in columns:
            print_distribution(table, column_name)

    print("\nTIMESTAMP RANGES")
    print("=" * 85)

    timestamp_columns = {
        "orders": "order_timestamp",
        "payments": "payment_timestamp",
        "delivery_events": "event_timestamp",
        "refunds": "requested_at",
    }

    for dataset, column_name in timestamp_columns.items():
        table = (
            catalog.load_table((DEFAULT_NAMESPACE, dataset))
            .scan(selected_fields=[column_name])
            .to_arrow()
        )

        values = [
            value for value in table[column_name].to_pylist() if value is not None
        ]

        print(f"\n{dataset}.{column_name}")
        if values:
            print(f"  Earliest: {min(values)}")
            print(f"  Latest:   {max(values)}")
        else:
            print("  No valid timestamps")

    print("\nNULL COUNTS")
    print("=" * 85)

    for dataset in PROFILE_COLUMNS:
        table = catalog.load_table((DEFAULT_NAMESPACE, dataset)).scan().to_arrow()

        print(f"\n{dataset}")

        for column_name in table.column_names:
            null_count = table[column_name].null_count
            if null_count:
                print(f"  {column_name:<30} {null_count:>10,}")

    print("\nBusiness data profiling completed.")


if __name__ == "__main__":
    main()
