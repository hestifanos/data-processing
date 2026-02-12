from google.cloud import pubsub_v1
import glob
import json
import os


SUBSCRIPTION_ID = "processed-sub"


def load_credentials():
    """Load the first JSON service account file found in the directory."""
    files = glob.glob("*.json")
    if not files:
        raise FileNotFoundError("Service account JSON key not found.")
    os.environ["GOOGLE_APPLICATION_CREDENTIALS"] = files[0]
    print(f"Using credentials file: {files[0]}")


def callback(message: pubsub_v1.subscriber.message.Message) -> None:
    """Process incoming Pub/Sub messages."""
    try:
        record = json.loads(message.data.decode("utf-8"))

        print("Consumed record:")
        for key, value in record.items():
            print(f"  {key}: {value}")
        print("-" * 40)

        message.ack()

    except Exception as e:
        print("Failed to process message:", e)
        message.nack()


def start_subscriber(project_id):
    subscriber = pubsub_v1.SubscriberClient()
    subscription_path = subscriber.subscription_path(project_id, SUBSCRIPTION_ID)

    print(f"Listening for messages on {subscription_path}...\n")

    with subscriber:
        streaming_pull_future = subscriber.subscribe(
            subscription_path,
            callback=callback,
        )

        try:
            streaming_pull_future.result()
        except KeyboardInterrupt:
            streaming_pull_future.cancel()


def main():
    project_id = "cedar-freedom-478620-g6"

    if not project_id:
        raise ValueError("project_id must be set.")

    load_credentials()
    start_subscriber(project_id)


if __name__ == "__main__":
    main()
