"""Small 8E tests: frozen splits, metrics, and non-negative clipping."""
import unittest
from datetime import datetime

from pyspark.sql import SparkSession
from pyspark.sql.types import StructType, StructField, IntegerType, TimestampNTZType

import step8e_evaluate_models as e


class MetricTest(unittest.TestCase):
    def test_raw_and_clipped_metrics(self):
        pairs = [(0.0, -2.0), (2.0, 1.0), (4.0, 5.0)]
        raw = e.score_pairs(pairs)
        clipped = e.score_pairs([(y, e.clip(p)) for y, p in pairs])
        self.assertEqual(raw["negative_count"], 1)
        self.assertEqual(clipped["negative_count"], 0)
        self.assertAlmostEqual(raw["mae"], 4 / 3)
        self.assertAlmostEqual(clipped["mae"], 2 / 3)
        self.assertAlmostEqual(raw["bias"], -2 / 3)
        self.assertEqual(e.clip(-0.1), 0.0)
        self.assertEqual(e.clip(3.0), 3.0)


class SplitTest(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.spark = (SparkSession.builder.master("local[1]").appName("Step8ETests")
                     .config("spark.driver.memory", "2g")
                     .config("spark.sql.session.timeZone", "UTC")
                     .config("spark.sql.timestampType", "TIMESTAMP_NTZ").getOrCreate())

    @classmethod
    def tearDownClass(cls):
        cls.spark.stop()

    def test_disjoint_temporal_periods(self):
        hours = [datetime(2026, 1, 8), datetime(2026, 4, 8),
                 datetime(2026, 7, 8), datetime(2026, 7, 19, 23),
                 datetime(2026, 7, 20), datetime(2026, 7, 31, 23),
                 datetime(2026, 10, 8)]
        rows = [(2026, h.month, h) for h in hours]
        schema = StructType([StructField("year", IntegerType()), StructField("month", IntegerType()),
                             StructField("pickup_hour", TimestampNTZType())])
        frame = self.spark.createDataFrame(rows, schema)
        self.assertEqual(e.split_filter(frame, "train", "april_LR").count(), 1)
        self.assertEqual(e.split_filter(frame, "train", "jan_apr_LR").count(), 2)
        self.assertEqual(e.split_filter(frame, "validation", "jan_apr_LR").count(), 2)
        self.assertEqual(e.split_filter(frame, "test", "jan_apr_LR").count(), 2)
        self.assertNotIn("2026-10", e.SELECTION)


if __name__ == "__main__":
    unittest.main()
