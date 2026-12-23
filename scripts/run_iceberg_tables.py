"""Create local FreshRoute Iceberg tables from Silver Parquet data."""

from freshroute.iceberg.table_manager import (
    IcebergTableError,
    create_iceberg_tables,
)


def main() -> None:
    """Run Iceberg table creation and print the results."""
    print()
    print("FreshRoute Iceberg Table Creation")
    print("=" * 68)

    try:
        summary = create_iceberg_tables()
    except IcebergTableError as exc:
        raise SystemExit(f"\nIceberg table creation failed: {exc}") from exc

    print(f"Namespace:          {summary['namespace']}")
    print(f"Datasets:           {summary['datasets']}")
    print(f"Total rows:         {summary['total_rows']:,}")
    print(f"Tables created:     {summary['created']}")
    print(f"Existing verified:  {summary['verified_existing']}")
    print()
    print("Dataset results")
    print("-" * 68)

    for result in summary["results"]:
        print(
            f"{result['table']:<35} "
            f"rows={result['rows']:>9,}  "
            f"columns={result['columns']:>3}  "
            f"{result['status']}"
        )

    print()
    print("Iceberg table creation completed.")


if __name__ == "__main__":
    main()
