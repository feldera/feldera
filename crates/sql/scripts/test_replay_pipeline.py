import unittest

from replay_pipeline import check_step, read_records, record_json


class ReplayRows(unittest.TestCase):
    def test_decimal_precision_and_numeric_equality(self):
        value = read_records('[0.000, -0.0, 1e2, 12345678901234567890.123456789012345678]')
        self.assertEqual(record_json(value), '[0,0,100,12345678901234567890.123456789012345678]')

    def test_boolean_and_number_are_distinct(self):
        step = {"expected": {"v": [{"insert": {"x": True}}]}}
        with self.assertRaisesRegex(ValueError, "Replay step 0"):
            check_step(0, step, {"v": [{"insert": {"x": 1}}]}, {"v"})
