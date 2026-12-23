"""Run the FreshRoute Gold Iceberg analytics pipeline."""

from freshroute.gold.iceberg_writer import (
    create_gold_iceberg_tables,
)


def main() -> None:
    """Build Gold tables and print the execution summary."""
    summary = create_gold_iceberg_tables()

    print()
    print("FreshRoute Gold Iceberg pipeline")
    print("=" * 85)

    for result in summary["results"]:
        print(
            f"{result['dataset']:<32} "
            f"rows={result['rows']:>8,} "
            f"columns={result['columns']:>3} "
            f"status={result['status']}"
        )

    print("=" * 85)
    print(f"Namespace         : {summary['namespace']}")
    print(f"Gold tables       : {summary['datasets']}")
    print(f"Total rows        : {summary['total_rows']:,}")
    print(f"Created           : {summary['created']}")
    print(f"Verified existing : {summary['verified_existing']}")


if __name__ == "__main__":
    main()
