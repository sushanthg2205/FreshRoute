"""Verify persisted FreshRoute Gold Iceberg analytics tables."""

from freshroute.gold.iceberg_writer import (
    GOLD_ROWS_PROPERTY,
    GoldIcebergError,
)
from freshroute.iceberg.catalog import (
    DEFAULT_NAMESPACE,
    get_catalog,
)

GOLD_TABLES = (
    "gold_business_kpis",
    "gold_daily_sales",
    "gold_product_performance",
    "gold_store_performance",
    "gold_customer_analytics",
    "gold_delivery_performance",
    "gold_partner_performance",
    "gold_payment_analytics",
    "gold_inventory_health",
)


def main() -> None:
    """Read and verify Gold tables without modifying them."""
    catalog = get_catalog()

    verified = 0
    total_rows = 0
    failures = []

    print()
    print("FreshRoute Gold Analytics Verification")
    print("=" * 85)

    for dataset in GOLD_TABLES:
        identifier = (DEFAULT_NAMESPACE, dataset)

        if not catalog.table_exists(identifier):
            failures.append(f"Missing table: {dataset}")
            print(f"{dataset:<32} MISSING")
            continue

        table = catalog.load_table(identifier)
        arrow_table = table.scan().to_arrow()

        actual_rows = arrow_table.num_rows
        columns = arrow_table.num_columns
        expected_rows = table.properties.get(GOLD_ROWS_PROPERTY)

        if expected_rows is None:
            failures.append(f"Missing row metadata: {dataset}")
            status = "FAILED"
        elif expected_rows != str(actual_rows):
            failures.append(
                f"Row count mismatch: {dataset}, "
                f"expected={expected_rows}, actual={actual_rows}"
            )
            status = "FAILED"
        else:
            verified += 1
            total_rows += actual_rows
            status = "PASSED"

        print(
            f"{dataset:<32} rows={actual_rows:>8,} columns={columns:>3} status={status}"
        )

        if dataset == "gold_business_kpis":
            print("\nBusiness KPI values:")
            print(arrow_table.to_pandas().to_string(index=False))
            print()

    print("=" * 85)
    print(f"Tables verified : {verified}/{len(GOLD_TABLES)}")
    print(f"Total rows      : {total_rows:,}")

    if failures:
        print("\nVerification failures:")

        for failure in failures:
            print(f"- {failure}")

        raise GoldIcebergError("Gold analytics verification failed.")

    print("Gold analytics verification: PASSED")


if __name__ == "__main__":
    main()
