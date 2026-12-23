"""Run the FreshRoute local streaming event producer."""

import argparse
import sys
from pathlib import Path

PROJECT_ROOT = Path(__file__).resolve().parents[1]

if str(PROJECT_ROOT) not in sys.path:
    sys.path.insert(0, str(PROJECT_ROOT))

from freshroute.ingestion.stream_producer import (  # noqa: E402
    StreamProducerError,
    produce_delivery_events,
)


def main() -> int:
    """Parse command-line arguments and produce streaming events."""
    parser = argparse.ArgumentParser(
        description="Convert delivery_events.csv into JSONL stream events."
    )
    parser.add_argument(
        "--input",
        type=Path,
        default=PROJECT_ROOT / "data" / "raw" / "delivery_events.csv",
        help="Path to the source delivery events CSV.",
    )
    parser.add_argument(
        "--output",
        type=Path,
        default=(PROJECT_ROOT / "data" / "stream" / "events" / "delivery_events.jsonl"),
        help="Path for the generated JSONL event stream.",
    )
    parser.add_argument(
        "--limit",
        type=int,
        default=None,
        help="Maximum number of events to produce. Defaults to all events.",
    )
    args = parser.parse_args()

    try:
        summary = produce_delivery_events(
            input_path=args.input,
            output_path=args.output,
            limit=args.limit,
        )
    except StreamProducerError as exc:
        print(f"Streaming producer failed: {exc}")
        return 1

    print("\nFreshRoute streaming event producer")
    print("=" * 48)
    print(f"Input file          : {summary['input_file']}")
    print(f"Output file         : {summary['output_file']}")
    print(f"Events written      : {summary['events_written']:,}")
    print(f"Timestamp assumption: {summary['timestamp_assumption']}")
    print("\nStreaming event production completed.")

    return 0


if __name__ == "__main__":
    raise SystemExit(main())
