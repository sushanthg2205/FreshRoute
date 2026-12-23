"""Run FreshRoute batch Bronze processing."""

from config.settings import BRONZE_DATA_DIR, CHECKPOINT_DIR

from freshroute.bronze.batch_processor import process_bronze_batch


def main() -> int:
    """Execute batch Bronze processing and print its summary."""
    result = process_bronze_batch(
        batch_manifest_path=CHECKPOINT_DIR / "batch_ingestion_manifest.json",
        bronze_root=BRONZE_DATA_DIR,
        output_root=BRONZE_DATA_DIR / "parquet",
        output_manifest_path=CHECKPOINT_DIR / "bronze_batch_manifest.json",
    )

    print("\nFreshRoute Bronze batch processing")
    print("=" * 52)
    print(f"Datasets found : {result['datasets_found']}")
    print(f"Processed      : {result['processed']}")
    print(f"Skipped        : {result['skipped']}")
    print(f"Total rows     : {result['total_rows']:,}")

    for item in result["results"]:
        print(f"{item['dataset']:<22} {item['rows']:>10,} {item['status']}")

    return 0


if __name__ == "__main__":
    raise SystemExit(main())
