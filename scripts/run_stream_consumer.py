"""Run the FreshRoute local streaming event consumer."""

import argparse
import sys
from pathlib import Path

PROJECT_ROOT = Path(__file__).resolve().parents[1]

if str(PROJECT_ROOT) not in sys.path:
    sys.path.insert(0, str(PROJECT_ROOT))

from freshroute.ingestion.stream_consumer import (  # noqa: E402
    StreamConsumerError,
    consume_stream,
    get_consumer_status,
)


def main() -> int:
    """Run the consumer or display its checkpoint status."""
    parser = argparse.ArgumentParser(
        description="Consume FreshRoute JSONL events with checkpoints."
    )
    parser.add_argument(
        "--input",
        type=Path,
        default=(PROJECT_ROOT / "data" / "stream" / "events" / "delivery_events.jsonl"),
        help="Path to the JSONL event stream.",
    )
    parser.add_argument(
        "--database",
        type=Path,
        default=(PROJECT_ROOT / "data" / "stream" / "consumer" / "stream_consumer.db"),
        help="SQLite database for processed events and checkpoints.",
    )
    parser.add_argument(
        "--batch-size",
        type=int,
        default=100,
        help="Number of events committed in each transaction.",
    )
    parser.add_argument(
        "--max-events",
        type=int,
        default=None,
        help="Maximum events to consume in this run.",
    )
    parser.add_argument(
        "--status",
        action="store_true",
        help="Display the current checkpoint without consuming events.",
    )
    args = parser.parse_args()

    try:
        if args.status:
            summary = get_consumer_status(args.database)
            print("\nFreshRoute streaming consumer status")
        else:
            summary = consume_stream(
                input_path=args.input,
                database_path=args.database,
                batch_size=args.batch_size,
                max_events=args.max_events,
            )
            print("\nFreshRoute streaming consumer")
    except StreamConsumerError as exc:
        print(f"Streaming consumer failed: {exc}")
        return 1

    print("=" * 48)

    for key, value in summary.items():
        print(f"{key.replace('_', ' ').title():30}: {value}")

    return 0


if __name__ == "__main__":
    raise SystemExit(main())
