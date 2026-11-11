import argparse
import csv
import json
import logging
import os
import time
from pathlib import Path

from google.cloud import pubsub_v1

logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)


def parse_optional_float(value: str | None) -> float | None:
    if value is None or not value.strip():
        return None
    return float(value)


def build_record(row: dict[str, str | None]) -> dict[str, object]:
    return {
        "time": parse_optional_float(row.get("time")),
        "profile_name": row.get("profileName"),
        "temperature": parse_optional_float(row.get("temperature")),
        "humidity": parse_optional_float(row.get("humidity")),
        "pressure": parse_optional_float(row.get("pressure")),
    }


def publish_csv(
    project_id: str,
    topic_name: str,
    csv_path: Path,
    interval_seconds: float,
) -> None:
    publisher = pubsub_v1.PublisherClient()
    topic_path = publisher.topic_path(project_id, topic_name)
    failures = 0

    with csv_path.open(newline="", encoding="utf-8") as csv_file:
        reader = csv.DictReader(csv_file)
        required_columns = {"time", "profileName", "temperature", "humidity", "pressure"}
        missing_columns = required_columns.difference(reader.fieldnames or [])
        if missing_columns:
            missing = ", ".join(sorted(missing_columns))
            raise ValueError(f"CSV is missing required columns: {missing}")

        for line_number, row in enumerate(reader, start=2):
            try:
                record = build_record(row)
                data = json.dumps(record, allow_nan=False).encode("utf-8")
                publisher.publish(topic_path, data).result()
            except (TypeError, ValueError, TimeoutError) as error:
                failures += 1
                logger.error("Could not publish CSV line %d: %s", line_number, error)
                continue

            logger.info("Published CSV line %d", line_number)
            if interval_seconds:
                time.sleep(interval_seconds)

    if failures:
        raise RuntimeError(f"Failed to publish {failures} CSV record(s).")


def main() -> None:
    parser = argparse.ArgumentParser(description="Publish smart-meter CSV rows to Pub/Sub.")
    parser.add_argument(
        "--project",
        default=os.environ.get("GCP_PROJECT_ID"),
        help="Google Cloud project ID (or set GCP_PROJECT_ID).",
    )
    parser.add_argument(
        "--topic",
        default=os.environ.get("PUBSUB_TOPIC_ID", "smartMeter-sub"),
        help="Pub/Sub topic ID (or set PUBSUB_TOPIC_ID).",
    )
    parser.add_argument(
        "--csv",
        type=Path,
        default=Path(__file__).with_name("Labels.csv"),
        help="Input CSV file.",
    )
    parser.add_argument(
        "--interval",
        type=float,
        default=0.2,
        help="Delay between published messages in seconds.",
    )
    args = parser.parse_args()

    if not args.project:
        parser.error("Set GCP_PROJECT_ID or pass --project.")
    if not args.topic.strip():
        parser.error("The topic ID cannot be empty.")
    if args.interval < 0:
        parser.error("--interval cannot be negative.")

    publish_csv(args.project, args.topic, args.csv, args.interval)


if __name__ == "__main__":
    main()
