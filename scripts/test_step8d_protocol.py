"""Offline tests for frozen 8D splits and forbidden feature inputs."""
import unittest
from datetime import datetime, timedelta

import step8d_protocol as p


class ProtocolTest(unittest.TestCase):
    def test_chronological_split_boundaries(self):
        self.assertEqual(p.split_for(2026, 1, datetime(2026, 1, 8)), "train")
        self.assertEqual(p.split_for(2026, 4, datetime(2026, 4, 8)), "train")
        self.assertEqual(p.split_for(2026, 7, datetime(2026, 7, 7, 23)), "excluded")
        self.assertEqual(p.split_for(2026, 7, p.VALIDATION_START), "validation")
        self.assertEqual(p.split_for(2026, 7, p.TEST_START - timedelta(hours=1)), "validation")
        self.assertEqual(p.split_for(2026, 7, p.TEST_START), "reserved_test_8e")
        self.assertEqual(p.split_for(2026, 10, datetime(2026, 10, 8)), "excluded")

    def test_no_test_or_contemporary_feature_in_fit(self):
        self.assertLess(p.VALIDATION_START, p.TEST_START)
        self.assertFalse(set(p.BASE_NUMERIC + p.CATEGORICAL) & p.FORBIDDEN_FEATURE_COLUMNS)
        p.assert_allowed_features(p.BASE_NUMERIC + p.CATEGORICAL)
        with self.assertRaises(ValueError):
            p.assert_allowed_features(["pickup_count", "lag_24h"])
        with self.assertRaises(ValueError):
            p.assert_allowed_features(["avg_total_amount_clean"])


if __name__ == "__main__":
    unittest.main()
