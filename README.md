# Smart Meter Data Processing

A Google Cloud data-streaming example that publishes sensor-like rows from `Labels.csv`, transforms Pub/Sub messages with Apache Beam, and consumes processed records.

## Requirements

- Python 3.10 or newer
- Google Cloud project with Pub/Sub topics/subscriptions and a Beam-compatible runner
- Application Default Credentials with the required Pub/Sub and runner permissions

Install dependencies in a virtual environment:

```bash
python -m venv .venv
source .venv/bin/activate
python -m pip install apache-beam[gcp] google-cloud-pubsub
```

Set project, topic, and subscription configuration for your own cloud resources before running the scripts. Use `gcloud auth application-default login` or a protected service-account key through `GOOGLE_APPLICATION_CREDENTIALS`; do not commit credentials. Review the sample CSV schema and the conversion logic before publishing records.

## Components

- `producer.py`: publishes CSV records to Pub/Sub.
- `smartmeter_dataflow.py`: accepts fully qualified `--input` and `--output` Pub/Sub topic paths, validates records, and converts pressure to psi and temperature to Fahrenheit in a streaming Beam pipeline.
- `consumer.py`: reads output messages from a subscription.
- `Labels.csv`: sample sensor records.

Cloud runs can incur charges. Use a development project and verify resource names and permissions before launching a streaming job.

The producer accepts `--project`, `--topic`, `--csv`, and `--interval`; project and topic can also be supplied as `GCP_PROJECT_ID` and `PUBSUB_TOPIC_ID`. The consumer uses `GCP_PROJECT_ID` and `PUBSUB_SUBSCRIPTION_ID`.
