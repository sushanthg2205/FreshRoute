"""Run FreshRoute batch ingestion."""

import sys
from pathlib import Path

PROJECT_ROOT = Path(__file__).resolve().parents[1]

if str(PROJECT_ROOT) not in sys.path:
    sys.path.insert(0, str(PROJECT_ROOT))

from config.settings import BRONZE_DATA_DIR, CHECKPOINT_DIR, RAW_DATA_DIR  # noqa: E402

from freshroute.ingestion.batch_ingestor import (  # noqa: E402
    BatchIngestionError,
    ingest_batch,
)


def main() -> int:
    """Execute batch ingestion and print its summary."""
    manifest_path = CHECKPOINT_DIR / "batch_ingestion_manifest.json"

    print("\nFreshRoute Batch Ingestion")
    print("=" * 65)

    try:
        summary = ingest_batch(
            raw_dir=RAW_DATA_DIR,
            bronze_dir=BRONZE_DATA_DIR,
            manifest_path=manifest_path,
        )
    except BatchIngestionError as exc:
        print(f"\nBATCH INGESTION FAILED: {exc}")
        return 1

    print(f"Run ID:          {summary['run_id']}")
    print(f"Datasets found:  {summary['datasets_found']}")
    print(f"Newly ingested:  {summary['ingested']}")
    print(f"Skipped:         {summary['skipped']}")
    print(f"Total rows:      {summary['total_rows']:,}")

    print("\nDataset results")
    print("-" * 65)

    for result in summary["results"]:
        print(f"{result['dataset']:<22} {result['rows']:>10,} rows  {result['status']}")

    print(f"\nManifest: {manifest_path}")
    print("\nBatch ingestion completed successfully.")

    return 0


if __name__ == "__main__":
    raise SystemExit(main())
