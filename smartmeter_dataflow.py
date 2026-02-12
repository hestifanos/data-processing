import apache_beam as beam
from apache_beam.options.pipeline_options import PipelineOptions
import argparse
import json


# ---------------------------
# Transformation Functions
# ---------------------------

def decode_message(message):
    return message.decode("utf-8")


def parse_json(text):
    return json.loads(text)


def has_required_fields(record):
    return (
        record.get("pressure") is not None
        and record.get("temperature") is not None
    )


class UnitConverter(beam.DoFn):
    def process(self, record):
        pressure = record.get("pressure")
        temperature = record.get("temperature")

        # Unit conversion
        converted_record = dict(record)  # avoid mutating original

        converted_record["pressure"] = pressure / 6.895
        converted_record["temperature"] = temperature * 1.8 + 32
        converted_record["pressure_unit"] = "psi"
        converted_record["temperature_unit"] = "F"

        yield converted_record


def to_json_string(record):
    return json.dumps(record)


def encode_bytes(text):
    return text.encode("utf-8")


# ---------------------------
# Pipeline Runner
# ---------------------------

def build_pipeline(pipeline, input_topic, output_topic):

    input_stream = (
        pipeline
        | "ReadMessages" >> beam.io.ReadFromPubSub(topic=input_topic)
    )

    processed_stream = (
        input_stream
        | "DecodeUTF8" >> beam.Map(decode_message)
        | "ParseJSON" >> beam.Map(parse_json)
        | "ValidateFields" >> beam.Filter(has_required_fields)
        | "ApplyUnitConversion" >> beam.ParDo(UnitConverter())
        | "SerializeJSON" >> beam.Map(to_json_string)
        | "EncodeUTF8" >> beam.Map(encode_bytes)
    )

    processed_stream | "PublishResults" >> beam.io.WriteToPubSub(
        topic=output_topic
    )


def run():
    parser = argparse.ArgumentParser(description="Streaming Unit Conversion Pipeline")
    parser.add_argument("--input", required=True, help="Input Pub/Sub topic")
    parser.add_argument("--output", required=True, help="Output Pub/Sub topic")

    args, pipeline_args = parser.parse_known_args()

    pipeline_options = PipelineOptions(
        pipeline_args,
        streaming=True,
        save_main_session=True
    )

    with beam.Pipeline(options=pipeline_options) as pipeline:
        build_pipeline(pipeline, args.input, args.output)


if __name__ == "__main__":
    run()
