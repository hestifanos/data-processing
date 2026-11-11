import json
import logging
import os
from concurrent.futures import CancelledError

from google.cloud import pubsub_v1

logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)


def process_message(message: pubsub_v1.subscriber.message.Message) -> None:
    try:
        record = json.loads(message.data.decode("utf-8"))
        if not isinstance(record, dict):
            raise ValueError("Expected a JSON object.")
    except (UnicodeDecodeError, json.JSONDecodeError, ValueError):
        logger.exception("Received an invalid JSON message.")
        message.nack()
        return

    logger.info("Received sensor record: %s", record)
    message.ack()


def main() -> None:
    project_id = os.environ.get("GCP_PROJECT_ID")
    subscription_id = os.environ.get("PUBSUB_SUBSCRIPTION_ID")
    if not project_id or not subscription_id:
        raise ValueError("GCP_PROJECT_ID and PUBSUB_SUBSCRIPTION_ID must be set.")

    subscriber = pubsub_v1.SubscriberClient()
    subscription_path = subscriber.subscription_path(project_id, subscription_id)
    logger.info("Listening for messages on %s", subscription_path)

    with subscriber:
        streaming_pull = subscriber.subscribe(
            subscription_path,
            callback=process_message,
        )
        try:
            streaming_pull.result()
        except KeyboardInterrupt:
            streaming_pull.cancel()
            try:
                streaming_pull.result()
            except CancelledError:
                logger.info("Subscriber stopped.")


if __name__ == "__main__":
    main()
