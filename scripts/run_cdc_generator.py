"""Run the FreshRoute local CDC event generator."""

import json

from config.settings import DATA_ROOT, SILVER_DATA_DIR

from freshroute.cdc.cdc_event_generator import generate_cdc_events


def main() -> None:
    """Generate CDC events from the validated Silver datasets."""
    result = generate_cdc_events(
        silver_manifest_path=DATA_ROOT / "checkpoints" / "silver_batch_manifest.json",
        silver_root=SILVER_DATA_DIR / "parquet",
        output_path=DATA_ROOT / "cdc" / "events" / "cdc_events.jsonl",
        seed=42,
    )

    print("\nFreshRoute CDC Event Generator")
    print("=" * 60)
    print(json.dumps(result, indent=2))


if __name__ == "__main__":
    main()
