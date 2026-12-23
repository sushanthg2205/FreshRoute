"""Demonstrate Iceberg snapshots, time travel, and rollback."""

import pyarrow as pa

from freshroute.iceberg.catalog import DEFAULT_NAMESPACE, get_catalog

DEMO_TABLE = "iceberg_demo"


def main() -> None:
    """Create two snapshots, query history, and roll back."""
    catalog = get_catalog()
    identifier = (DEFAULT_NAMESPACE, DEMO_TABLE)

    if catalog.table_exists(identifier):
        raise SystemExit(
            f"Demo table {DEFAULT_NAMESPACE}.{DEMO_TABLE} already exists. "
            "Inspect its state before running this demonstration again."
        )

    schema = pa.schema(
        [
            pa.field("id", pa.int64(), nullable=False),
            pa.field("product", pa.string(), nullable=False),
            pa.field("quantity", pa.int64(), nullable=False),
        ]
    )

    print("\nFreshRoute Iceberg Snapshot Demo")
    print("=" * 65)

    # Create a dedicated demonstration table.
    table = catalog.create_table(
        identifier=identifier,
        schema=schema,
        properties={"format-version": "2"},
    )

    # Snapshot 1: initial data.
    initial_data = pa.Table.from_pylist(
        [
            {"id": 1, "product": "Milk", "quantity": 10},
            {"id": 2, "product": "Bread", "quantity": 20},
        ],
        schema=schema,
    )
    table.append(initial_data)

    table = catalog.load_table(identifier)
    snapshot_1 = table.current_snapshot().snapshot_id

    print(f"\nSnapshot 1 ID: {snapshot_1}")
    print(f"Snapshot 1 rows: {table.scan().to_arrow().num_rows}")

    # Snapshot 2: append one more product.
    additional_data = pa.Table.from_pylist(
        [
            {"id": 3, "product": "Eggs", "quantity": 30},
        ],
        schema=schema,
    )
    table.append(additional_data)

    table = catalog.load_table(identifier)
    snapshot_2 = table.current_snapshot().snapshot_id

    print(f"\nSnapshot 2 ID: {snapshot_2}")
    print(f"Snapshot 2 rows: {table.scan().to_arrow().num_rows}")

    # Time travel: read the table as it existed in snapshot 1.
    historical_data = table.scan(snapshot_id=snapshot_1).to_arrow()

    historical_rows = historical_data.num_rows

    print("\nTIME TRAVEL")
    print("-" * 65)
    print(f"Rows at snapshot 1: {historical_rows}")
    print(historical_data.to_pylist())

    # Confirm the historical read did not change the current table.
    current_rows_before_rollback = table.scan().to_arrow().num_rows

    # Roll back the current table state to snapshot 1.
    table.manage_snapshots().rollback_to_snapshot(snapshot_1).commit()

    table = catalog.load_table(identifier)

    current_rows_after_rollback = table.scan().to_arrow().num_rows
    current_snapshot_id = table.current_snapshot().snapshot_id

    # Snapshot 2 should remain available for historical queries.
    snapshot_2_data = table.scan(snapshot_id=snapshot_2).to_arrow()

    print("\nROLLBACK")
    print("-" * 65)
    print(f"Rows before rollback: {current_rows_before_rollback}")
    print(f"Rows after rollback:  {current_rows_after_rollback}")
    print(f"Current snapshot ID:  {current_snapshot_id}")
    print(f"Snapshot 2 historical rows: {snapshot_2_data.num_rows}")

    # Validate the demonstration.
    checks = {
        "Snapshot 1 contains 2 rows": historical_rows == 2,
        "Snapshot 2 contains 3 rows": current_rows_before_rollback == 3,
        "Rollback restores 2 rows": current_rows_after_rollback == 2,
        "Snapshot 1 is current": current_snapshot_id == snapshot_1,
        "Snapshot 2 remains queryable": snapshot_2_data.num_rows == 3,
    }

    print("\nVALIDATION")
    print("-" * 65)

    for description, passed in checks.items():
        print(f"{description}: {'PASS' if passed else 'FAIL'}")

    if not all(checks.values()):
        raise SystemExit("\nSnapshot demonstration FAILED.")

    print("\nIceberg snapshot, time-travel, and rollback demo PASSED.")


if __name__ == "__main__":
    main()
