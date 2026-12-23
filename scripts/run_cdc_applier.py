"""Run the FreshRoute CDC applier."""

from pathlib import Path

from freshroute.cdc.cdc_applier import apply_cdc_events

PROJECT_ROOT = Path(__file__).resolve().parents[1]
DATA_ROOT = PROJECT_ROOT / "data"

result = apply_cdc_events(
    silver_manifest_path=DATA_ROOT / "checkpoints" / "silver_batch_manifest.json",
    silver_root=DATA_ROOT / "silver" / "parquet",
    events_path=DATA_ROOT / "cdc" / "events" / "cdc_events.jsonl",
    output_root=DATA_ROOT / "cdc" / "applied",
)

print("\nFreshRoute CDC Applier")
print("=" * 65)
print(f"Events read:       {result['events_read']}")
print(f"Events applied:    {result['events_applied']}")
print(f"Operation counts:  {result['operation_counts']}")
print(f"Output directory:  {result['output_root']}")

print("\nDataset results")
print("-" * 65)

for dataset, summary in result["datasets"].items():
    print(f"{dataset:<20} rows={summary['row_count']:>10,}")

print("\nCDC application completed.")
