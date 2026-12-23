"""Run FreshRoute incremental batch processing."""

import json

from config.settings import BRONZE_DATA_DIR, CHECKPOINT_DIR, DATA_ROOT

from freshroute.incremental.batch_processor import run_incremental_batch


def main() -> None:
    """Execute incremental processing and print the run summary."""
    summary = run_incremental_batch(
        bronze_manifest_path=CHECKPOINT_DIR / "bronze_batch_manifest.json",
        bronze_root=BRONZE_DATA_DIR / "parquet",
        output_root=DATA_ROOT / "incremental",
        output_manifest_path=CHECKPOINT_DIR / "incremental_batch_manifest.json",
        watermark_path=CHECKPOINT_DIR / "incremental_watermarks.json",
    )

    print("\nFreshRoute Incremental Batch Processing")
    print("=" * 65)
    print(json.dumps(summary, indent=2, default=str))


if __name__ == "__main__":
    main()
