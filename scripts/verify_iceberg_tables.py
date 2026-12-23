"""Verify FreshRoute Iceberg table rows and snapshot history."""

from freshroute.iceberg.catalog import DEFAULT_NAMESPACE, get_catalog

EXPECTED_ROWS = {
    "customers": 10_000,
    "delivery_events": 216_772,
    "delivery_partners": 1_000,
    "inventory": 20_000,
    "order_items": 99_824,
    "orders": 50_000,
    "payments": 50_000,
    "products": 5_000,
    "refunds": 2_500,
    "stores": 100,
}


def main() -> None:
    """Verify table counts and snapshot metadata."""
    catalog = get_catalog()

    print()
    print("FreshRoute Iceberg Verification")
    print("=" * 76)

    total_rows = 0
    failures = 0

    for dataset, expected_rows in EXPECTED_ROWS.items():
        identifier = (DEFAULT_NAMESPACE, dataset)

        if not catalog.table_exists(identifier):
            print(f"{dataset:<22} MISSING TABLE")
            failures += 1
            continue

        table = catalog.load_table(identifier)
        actual_rows = table.scan().to_arrow().num_rows
        snapshots = list(table.snapshots())

        passed = actual_rows == expected_rows and len(snapshots) >= 1
        status = "PASS" if passed else "FAIL"

        if not passed:
            failures += 1

        total_rows += actual_rows

        print(
            f"{dataset:<22} "
            f"rows={actual_rows:>9,} "
            f"snapshots={len(snapshots):>3} "
            f"{status}"
        )

        for snapshot in snapshots:
            print(
                f"  Snapshot ID: {snapshot.snapshot_id} "
                f"Operation: {snapshot.summary.operation}"
            )

    print("-" * 76)
    print(f"Total rows: {total_rows:,}")
    print(f"Expected rows: {sum(EXPECTED_ROWS.values()):,}")
    print(f"Failures: {failures}")

    if failures:
        raise SystemExit("Iceberg verification FAILED.")

    print("\nAll Iceberg tables and snapshots verified.")


if __name__ == "__main__":
    main()
