"""Small Spark tests for seasonal grids and causal windows; no model training."""
import unittest
from datetime import datetime, timedelta

from pyspark.sql import SparkSession, functions as F
from pyspark.sql.types import StructType, StructField, IntegerType, LongType, StringType, DoubleType, BooleanType, TimestampNTZType, DateType

import step8c_build_features_multimonth as c


class FeatureTest(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.spark = (SparkSession.builder.master("local[1]").appName("Step8CTests")
                     .config("spark.driver.memory", "2g")
                     .config("spark.sql.session.timeZone", "UTC")
                     .config("spark.sql.timestampType", "TIMESTAMP_NTZ").getOrCreate())

    @classmethod
    def tearDownClass(cls):
        cls.spark.stop()

    def small_grid(self):
        rows = []
        for month in (1, 4):
            start = datetime(2026, month, 1)
            for index in range(169):
                hour = start + timedelta(hours=index)
                demand = (index + 1) if month == 1 else (0 if index == 0 else index + 10)
                rows.append((1, "Manhattan", "Yellow Zone", 1.0, hour, hour.date(),
                             hour.hour, ((hour.weekday()) % 7) + 1, hour.weekday() >= 5,
                             hour.strftime("%Y-%m-%dT%H"), 2026, month, demand))
        schema = StructType([
            StructField("PULocationID", IntegerType()), StructField("Borough", StringType()),
            StructField("service_zone", StringType()), StructField("area_km2", DoubleType()),
            StructField("pickup_hour", TimestampNTZType()), StructField("pickup_date", DateType()),
            StructField("hour", IntegerType()), StructField("day_of_week", IntegerType()),
            StructField("is_weekend", BooleanType()), StructField("civil_hour_id", StringType()),
            StructField("year", IntegerType()), StructField("month", IntegerType()),
            StructField("pickup_count", LongType())])
        return self.spark.createDataFrame(rows, schema)

    def test_causal_windows_reset_and_zero_is_not_null(self):
        grid = self.small_grid()
        features = c.build_features(grid)
        first_april = features.where((F.col("month") == 4) & (F.col("period_hour_index") == 0)).first()
        self.assertEqual(first_april["pickup_count"], 0)
        self.assertIsNone(first_april["lag_1h"])
        self.assertIsNone(first_april["rolling_mean_3h"])
        second_april = features.where((F.col("month") == 4) & (F.col("period_hour_index") == 1)).first()
        self.assertEqual(second_april["lag_1h"], 0.0)
        self.assertEqual(second_april["rolling_mean_3h"], 0.0)
        self.assertEqual(second_april["zone_cum_mean"], 0.0)
        last_april = features.where((F.col("month") == 4) & (F.col("period_hour_index") == 168)).first()
        self.assertEqual(last_april["lag_168h"], 0.0)
        self.assertEqual(last_april["lag_1h"], 177.0)
        self.assertEqual(last_april["rolling_mean_3h"], (175 + 176 + 177) / 3)
        self.assertEqual(features.where(F.col("lag_168h").isNull()).count(), 336)
        self.assertEqual(features.where(F.col("period_hour_index") >= 168).count(), 2)
        self.assertEqual(grid.count(), 338)  # warm-up stays in the complete grid

    def test_grid_key_completeness_and_conservation(self):
        grid = self.small_grid()
        row = grid.agg(F.count("*").alias("rows"), F.countDistinct(F.struct("PULocationID", "civil_hour_id")).alias("keys"),
                       F.sum("pickup_count").alias("pickups")).first()
        self.assertEqual(row["rows"], row["keys"])
        self.assertEqual(row["pickups"], sum(range(1, 170)) + sum(range(11, 179)))
        self.assertEqual(c.october_differences(grid, grid), 0)
        self.assertGreater(c.october_differences(grid, grid.where(F.col("month") == 1)), 0)

    def test_builder_keeps_real_zero_hours_and_excludes_special_pickups(self):
        source = self.spark.createDataFrame([
            (1, datetime(2026, 1, 1, 0), True),
            (1, datetime(2026, 1, 1, 0), True),
            (264, datetime(2026, 1, 1, 0), False)],
            StructType([StructField("PULocationID", IntegerType()),
                        StructField("tpep_pickup_datetime", TimestampNTZType()),
                        StructField("is_valid_nyc_pu", BooleanType())]))
        geo = self.spark.createDataFrame([(1, "A", "One", "Yellow", 1.0),
                                          (2, "A", "Two", "Yellow", 2.0)],
                                         ["PULocationID", "Borough", "Zone", "service_zone", "area_km2"])
        grid = c.build_grid(self.spark, source, geo, "2026-01")
        m = c.metrics(grid)
        self.assertEqual((m["rows"], m["zones"], m["hours"], m["keys"], m["pickups"]),
                         (1488, 2, 744, 1488, 2))
        first = grid.where((F.col("PULocationID") == 1) & (F.col("civil_hour_id") == "2026-01-01T00")).first()
        next_hour = grid.where((F.col("PULocationID") == 1) & (F.col("civil_hour_id") == "2026-01-01T01")).first()
        self.assertEqual(first["pickup_count"], 2)
        self.assertEqual(next_hour["pickup_count"], 0)

    def test_candidate_columns_exclude_contemporary_trip_metrics(self):
        self.assertNotIn("pickup_count", c.ML_COLUMNS)
        self.assertNotIn("label", c.ML_COLUMNS)
        for forbidden in ("total_revenue_clean", "avg_total_amount_clean", "avg_distance_clean"):
            self.assertNotIn(forbidden, c.ML_COLUMNS)


if __name__ == "__main__":
    unittest.main()
