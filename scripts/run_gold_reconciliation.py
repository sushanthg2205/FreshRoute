"""Run read-only FreshRoute Gold business reconciliation."""

from freshroute.gold.iceberg_writer import load_silver_datasets
from freshroute.gold.reconciliation import reconcile_gold
from freshroute.iceberg.catalog import DEFAULT_NAMESPACE, get_catalog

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
    catalog = get_catalog()
    silver = load_silver_datasets(catalog)

    gold = {}

    for dataset in GOLD_TABLES:
        identifier = (DEFAULT_NAMESPACE, dataset)

        if not catalog.table_exists(identifier):
            raise ValueError(f"Missing Gold table: {dataset}")

        gold[dataset] = catalog.load_table(identifier).scan().to_arrow().to_pandas()

    checks = reconcile_gold(silver, gold)

    print("\nFreshRoute Gold Business Reconciliation")
    print("=" * 85)

    for item in checks:
        status = "PASSED" if item["passed"] else "FAILED"

        print(
            f"{item['check']:<32} "
            f"expected={item['expected']:>16,.2f} "
            f"actual={item['actual']:>16,.2f} "
            f"{status}"
        )

    failed = sum(not item["passed"] for item in checks)

    print("=" * 85)
    print(f"Total checks : {len(checks)}")
    print(f"Passed       : {len(checks) - failed}")
    print(f"Failed       : {failed}")

    if failed:
        raise SystemExit(1)

    print("Business reconciliation: PASSED")


if __name__ == "__main__":
    main()
