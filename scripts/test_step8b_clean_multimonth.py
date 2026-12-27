"""Small Spark checks for the 8B schema and step-3 business rules."""
import unittest
from datetime import datetime

from pyspark.sql import SparkSession, functions as F
from pyspark.sql.types import StructType, StructField, TimestampNTZType, IntegerType, DoubleType, StringType

import step8b_clean_multimonth as b


class CleaningRulesTest(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.spark = (SparkSession.builder.master("local[1]").appName("Step8BTests")
                     .config("spark.driver.memory", "2g")
                     .config("spark.sql.session.timeZone", "UTC")
                     .config("spark.sql.timestampType", "TIMESTAMP_NTZ")
                     .getOrCreate())

    @classmethod
    def tearDownClass(cls):
        cls.spark.stop()

    def source(self, with_request=False):
        fields = [StructField("tpep_pickup_datetime", TimestampNTZType()),
                  StructField("tpep_dropoff_datetime", TimestampNTZType()),
                  StructField("PULocationID", IntegerType()), StructField("DOLocationID", IntegerType()),
                  StructField("trip_distance", DoubleType()), StructField("total_amount", DoubleType()),
                  StructField("fare_amount", DoubleType())]
        if with_request:
            fields.append(StructField("request_source", StringType()))
        rows = [
            (datetime(2026, 1, 1, 0), datetime(2026, 1, 1, 0, 10), 1, 2, -1.0, -5.0, 2.0),
            (datetime(2026, 1, 2, 1), None, 264, 2, 1.0, 10.0, 8.0),
            (datetime(2026, 2, 1, 0), datetime(2026, 2, 1, 0, 10), 1, 2, 1.0, 10.0, 8.0),
            (datetime(2026, 1, 3, 0), datetime(2026, 1, 2, 23), 1, 2, 1.0, 10.0, 8.0),
        ]
        if with_request:
            rows = [row + ("app",) for row in rows]
        return self.spark.createDataFrame(rows, StructType(fields))

    def test_missing_request_source_stays_unknown(self):
        df = b.harmonize(self.source())
        self.assertEqual(df.where(F.col("request_source").isNotNull()).count(), 0)
        self.assertEqual(df.where(F.col("request_source_available")).count(), 0)
        self.assertEqual(b.harmonize(self.source(True)).where(F.col("request_source_available")).count(), 4)

    def test_legacy_exclusions_and_secondary_anomalies(self):
        raw = b.harmonize(self.source())
        start, end = b.bounds("2026-01")
        valid, _ = b.exclusion_reasons(raw, start, end)
        self.assertEqual(raw.where(valid).count(), 2)
        lookup = self.spark.createDataFrame([(1, "A", "One", "B"), (2, "A", "Two", "B"),
                                             (264, "N/A", "Unknown", "N/A")],
                                            ["LocationID", "Borough", "Zone", "service_zone"])
        cleaned = b.enrich(raw.where(valid), lookup)
        self.assertEqual(cleaned.where(F.col("is_valid_nyc_pu")).count(), 1)
        self.assertEqual(cleaned.where(F.col("is_special_pu_zone")).count(), 1)
        self.assertEqual(cleaned.where(F.col("trip_distance_clean").isNull()).count(), 1)
        self.assertEqual(cleaned.where(F.col("total_amount_clean").isNull()).count(), 1)
        self.assertEqual(cleaned.where(F.col("is_ehail").isNull()).count(), 2)
        self.assertEqual(cleaned.select("civil_hour_id").first()[0], "2026-01-01T00")


if __name__ == "__main__":
    unittest.main()
