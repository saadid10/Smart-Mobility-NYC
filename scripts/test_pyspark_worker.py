"""Minimal local check of the configured Python driver and PySpark workers."""

import os
from pathlib import Path
import sys

from pyspark.sql import SparkSession


def worker_python(_value):
    import sys as worker_sys
    return worker_sys.executable


def main() -> None:
    driver = Path(sys.executable).resolve()
    configured = os.environ.get("PYSPARK_PYTHON")
    if not configured or Path(configured).resolve() != driver:
        raise RuntimeError("PYSPARK_PYTHON doit pointer vers l'interpréteur du driver")
    if os.environ.get("PYSPARK_DRIVER_PYTHON") != configured:
        raise RuntimeError("PYSPARK_DRIVER_PYTHON doit pointer vers le même interpréteur")
    spark = (SparkSession.builder.master("local[1]").appName("R01-worker-check")
             .config("spark.ui.enabled", "false")
             .config("spark.sql.session.timeZone", "UTC").getOrCreate())
    try:
        observed = spark.sparkContext.parallelize([1], 1).map(worker_python).collect()
        if [Path(value).resolve() for value in observed] != [driver]:
            raise RuntimeError(f"Interpréteur worker inattendu : {observed}")
        print(f"PYSPARK_WORKER_OK driver={driver} worker={observed[0]}")
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
