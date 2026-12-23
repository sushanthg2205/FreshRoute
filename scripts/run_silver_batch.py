"""Run the FreshRoute Silver batch processing pipeline."""

from config.settings import DATA_ROOT

from freshroute.silver.batch_processor import (
    SilverBatchError,
    process_silver_batch,
)


def main() -> int:
    """Execute Silver batch processing and print a summary."""
    bronze_manifest = DATA_ROOT / "checkpoints" / "bronze_batch_manifest.json"
    bronze_root = DATA_ROOT / "bronze" / "parquet"
    silver_root = DATA_ROOT / "silver" / "parquet"
    quarantine_root = DATA_ROOT / "quarantine"
    silver_manifest = DATA_ROOT / "checkpoints" / "silver_batch_manifest.json"

    try:
        result = process_silver_batch(
            bronze_manifest_path=bronze_manifest,
            bronze_root=bronze_root,
            silver_root=silver_root,
            quarantine_root=quarantine_root,
            output_manifest_path=silver_manifest,
        )
    except SilverBatchError as exc:
        print(f"\nSilver batch processing failed: {exc}")
        return 1

    print("\nFreshRoute Silver batch processing")
    print("=" * 75)

    for item in result["results"]:
        print(
            f"{item['dataset']:22s} "
            f"input={item['input_rows']:>9,} "
            f"valid={item['valid_rows']:>9,} "
            f"quarantine={item['quarantine_rows']:>7,} "
            f"status={item['status']}"
        )

    print("-" * 75)
    print(f"Datasets found:      {result['datasets_found']}")
    print(f"Datasets processed:  {result['processed']}")
    print(f"Datasets skipped:    {result['skipped']}")
    print(f"Total input rows:    {result['total_input_rows']:,}")
    print(f"Total valid rows:    {result['total_valid_rows']:,}")
    print(f"Total quarantined:   {result['total_quarantine_rows']:,}")
    print(f"Silver manifest:     {silver_manifest}")
    print("\nSilver batch processing completed.")

    return 0


if __name__ == "__main__":
    raise SystemExit(main())
