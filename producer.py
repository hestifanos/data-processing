from google.cloud import pubsub_v1
import csv
import json
import glob
import os
import time


TOPIC_NAME = "processed"
CSV_FILE = "Labels.csv"


def load_credentials():
    """Load the first JSON service account file found in the directory."""
    files = glob.glob("*.json")
    if not files:
        raise FileNotFoundError("Service account JSON key not found.")
    os.environ["GOOGLE_APPLICATION_CREDENTIALS"] = files[0]
    print(f"Using credentials file: {files[0]}")


def safe_float(value):
    """Safely convert value to float or return None."""
    return float(value) if value else None


def publish_csv(project_id):
    publisher = pubsub_v1.PublisherClient()
    topic_path = publisher.topic_path(project_id, TOPIC_NAME)

    print(f"Publishing messages to {topic_path}\n")

    with open(CSV_FILE, newline='', encoding="utf-8") as csvfile:
        reader = csv.DictReader(csvfile)

        for row in reader:
            try:
                record = {
                    "time": safe_float(row.get("time")),
                    "profile_name": row.get("profileName"),
                    "temperature": safe_float(row.get("temperature")),
                    "humidity": safe_float(row.get("humidity")),
                    "pressure": safe_float(row.get("pressure")),
                }

                message_data = json.dumps(record).encode("utf-8")

                future = publisher.publish(topic_path, message_data)
                future.result()  # Wait for publish confirmation

                print("Published:", record)
                time.sleep(0.2)

            except Exception as e:
                print("Failed to publish record:", e)


def main():
    project_id = "cedar-freedom-478620-g6"

    if not project_id:
        raise ValueError("project_id must be set.")

    load_credentials()
    publish_csv(project_id)


if __name__ == "__main__":
    main()
