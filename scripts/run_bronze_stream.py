"""Run the FreshRoute streaming Bronze pipeline."""

from pathlib import Path

from config.settings import BRONZE_DATA_DIR, CHECKPOINT_DIR

from freshroute.bronze.stream_processor import process_bronze_stream

PROJECT_ROOT = Path(__file__).resolve().parents[1]

INPUT_PATH = PROJECT_ROOT / "data" / "stream" / "events" / ("delivery_events.jsonl")

OUTPUT_ROOT = BRONZE_DATA_DIR / "parquet" / "streaming"

MANIFEST_PATH = CHECKPOINT_DIR / "bronze_stream_manifest.json"


def main() -> None:
    """Execute streaming Bronze processing and print its summary."""
    result = process_bronze_stream(
        input_path=INPUT_PATH,
        output_root=OUTPUT_ROOT,
        manifest_path=MANIFEST_PATH,
        batch_size=5000,
    )

    print("\nFreshRoute Streaming Bronze Processing")
    print("=" * 60)

    for key, value in result.items():
        print(f"{key:<25}: {value}")

    print("=" * 60)


if __name__ == "__main__":
    main()
