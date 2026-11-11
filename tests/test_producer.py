import unittest

from producer import build_record, parse_optional_float


class ProducerTests(unittest.TestCase):
    def test_blank_measurements_are_null(self):
        self.assertIsNone(parse_optional_float(""))
        self.assertIsNone(parse_optional_float(None))

    def test_record_normalizes_sensor_columns(self):
        record = build_record(
            {
                "time": "123.5",
                "profileName": "sensor-a",
                "temperature": "21.25",
                "humidity": "",
                "pressure": "100.0",
            }
        )

        self.assertEqual(
            record,
            {
                "time": 123.5,
                "profile_name": "sensor-a",
                "temperature": 21.25,
                "humidity": None,
                "pressure": 100.0,
            },
        )


if __name__ == "__main__":
    unittest.main()
