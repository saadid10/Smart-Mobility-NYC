"""Small, synthetic checks for the proposed civil-time contract."""

from datetime import date, datetime, timedelta, timezone
from pathlib import Path
import tempfile
import unittest
from zoneinfo import ZoneInfo

import pyarrow as pa
import pyarrow.parquet as pq

NY = ZoneInfo("America/New_York")


def civil_hour_id(value: datetime) -> str:
    if value.tzinfo is not None:
        raise ValueError("Expected a naive local timestamp")
    return value.strftime("%Y-%m-%dT%H")


def calendar_status(value: datetime) -> str:
    """Classify a local civil hour by round-tripping both folds through UTC."""
    valid_offsets = set()
    for fold in (0, 1):
        local = value.replace(tzinfo=NY, fold=fold)
        back = local.astimezone(timezone.utc).astimezone(NY)
        if back.replace(tzinfo=None) == value:
            valid_offsets.add(local.utcoffset())
    if not valid_offsets:
        return "nonexistent"
    return "repeated_collapsed" if len(valid_offsets) == 2 else "valid"


def civil_lag_id(value: datetime, days: int) -> str:
    return civil_hour_id(value - timedelta(days=days))


class TemporalContractTest(unittest.TestCase):
    def test_civil_boundaries_and_dst(self):
        self.assertEqual(civil_hour_id(datetime(2026, 2, 3, 10)), "2026-02-03T10")
        self.assertEqual(civil_hour_id(datetime(2026, 2, 4)), "2026-02-04T00")
        self.assertEqual(civil_hour_id(datetime(2026, 3, 1)), "2026-03-01T00")
        self.assertEqual(calendar_status(datetime(2026, 2, 3, 10)), "valid")
        self.assertEqual(calendar_status(datetime(2026, 3, 8, 2)), "nonexistent")
        self.assertEqual(calendar_status(datetime(2026, 11, 1, 1)), "repeated_collapsed")
        self.assertEqual(civil_lag_id(datetime(2026, 3, 9, 2), 1), "2026-03-08T02")
        self.assertEqual(civil_lag_id(datetime(2026, 11, 8, 1), 7), "2026-11-01T01")

    def test_arrow_and_spark_parquet(self):
        from pyspark.sql import SparkSession

        rows = [datetime(2026, 3, 8, 1), datetime(2026, 3, 8, 3),
                datetime(2026, 11, 1, 1)]
        table = pa.table({"pickup_local": pa.array(rows, type=pa.timestamp("us")),
                          "pickup_local_date": pa.array([date(2026, 3, 8)] * 2 + [date(2026, 11, 1)]),
                          "civil_hour_id": [civil_hour_id(x) for x in rows]})
        with tempfile.TemporaryDirectory() as temp:
            path = Path(temp) / "synthetic.parquet"
            pq.write_table(table, path)
            read = pq.read_table(path)
            self.assertEqual(read.schema.field("pickup_local").type, pa.timestamp("us"))
            self.assertEqual(read.column("civil_hour_id").to_pylist(),
                             ["2026-03-08T01", "2026-03-08T03", "2026-11-01T01"])
            spark = (SparkSession.builder.master("local[1]").appName("temporal-contract")
                     .config("spark.sql.session.timeZone", "UTC")
                     .config("spark.sql.timestampType", "TIMESTAMP_NTZ")
                     .config("spark.ui.enabled", "false").getOrCreate())
            try:
                df = spark.read.parquet(str(path))
                self.assertEqual(df.schema["pickup_local"].dataType.typeName(), "timestamp_ntz")
                self.assertEqual([r.civil_hour_id for r in df.orderBy("civil_hour_id").collect()],
                                 sorted(["2026-03-08T01", "2026-03-08T03", "2026-11-01T01"]))
            finally:
                spark.stop()


if __name__ == "__main__":
    unittest.main()
