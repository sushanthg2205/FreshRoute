"""Inspect schemas and row counts of all FreshRoute Iceberg tables."""

from freshroute.iceberg.catalog import DEFAULT_NAMESPACE, get_catalog

DATASETS = [
    "customers",
    "delivery_events",
    "delivery_partners",
    "inventory",
    "order_items",
    "orders",
    "payments",
    "products",
    "refunds",
    "stores",
]


def main() -> None:
    """Print Iceberg table schemas and row counts."""
    catalog = get_catalog()

    print()
    print("FreshRoute Iceberg Schema Inspection")
    print("=" * 85)

    for dataset in DATASETS:
        identifier = (DEFAULT_NAMESPACE, dataset)

        print()
        print(f"TABLE: {DEFAULT_NAMESPACE}.{dataset}")
        print("-" * 85)

        if not catalog.table_exists(identifier):
            print("ERROR: Table does not exist.")
            continue

        table = catalog.load_table(identifier)
        arrow_table = table.scan().to_arrow()

        print(f"Rows: {arrow_table.num_rows:,}")
        print(f"Columns: {len(arrow_table.schema)}")
        print()
        print("COLUMN NAME".ljust(35), "DATA TYPE".ljust(20), "NULLABLE")
        print("-" * 85)

        for field in arrow_table.schema:
            print(
                field.name.ljust(35),
                str(field.type).ljust(20),
                field.nullable,
            )

    print()
    print("=" * 85)
    print("Iceberg schema inspection completed.")


if __name__ == "__main__":
    main()
