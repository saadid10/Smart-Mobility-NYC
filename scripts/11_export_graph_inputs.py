"""Phase 6B: export read-only October 2026 taxi trips as GraphX inputs.

Run from the project root with a working Python 3.11 / PySpark 4.2.1 environment.
Only data/processed/graph/ is written. No Spark ML or GraphX computation occurs.
"""

from __future__ import annotations

import hashlib
import json
import math
import os
import sys
import time
import uuid
from datetime import datetime, timezone
from pathlib import Path

import pyspark
from pyspark import StorageLevel
from pyspark.sql import SparkSession, functions as F
from pyspark.sql.types import BooleanType, DoubleType, LongType, StringType, StructField, StructType


ROOT = Path(__file__).resolve().parents[1]
TRIPS_PATH = ROOT / "data/processed/yellow_taxi_clean.parquet"
ZONES_PATH = ROOT / "data/processed/taxi_zones_4326.geojson"
OUTPUT_BASE = ROOT / "data/processed/graph/2026-10"
SPECIAL_IDS = {264, 265}
EXPECTED_TRIPS = 4_366_059
EXPECTED_GEOGRAPHIC_PICKUPS = 4_359_650
EXPECTED_VERTICES = 263

VERTEX_SCHEMA = StructType([
    StructField("id", LongType(), False),
    StructField("Zone", StringType(), False),
    StructField("Borough", StringType(), False),
    StructField("service_zone", StringType(), True),
    StructField("centroid_lon", DoubleType(), False),
    StructField("centroid_lat", DoubleType(), False),
    StructField("area_km2", DoubleType(), False),
])
EDGE_SCHEMA = StructType([
    StructField("src", LongType(), True),
    StructField("dst", LongType(), True),
    StructField("trip_count", LongType(), False),
    StructField("is_self_loop", BooleanType(), False),
])
EXCLUDED_SCHEMA = StructType([
    StructField("reason", StringType(), False),
    StructField("src", LongType(), True),
    StructField("dst", LongType(), True),
    StructField("trip_count", LongType(), False),
])


def require(condition: bool, message: str) -> None:
    if not condition:
        raise AssertionError(message)


def source_fingerprint(path: Path) -> dict:
    """Hash only the source files actually consumed, without loading them in RAM."""
    files = sorted(path.glob("part-*.parquet")) if path.is_dir() else [path]
    require(bool(files) and all(item.is_file() for item in files), f"Source missing: {path}")
    entries = []
    for item in files:
        digest = hashlib.sha256()
        with item.open("rb") as stream:
            for block in iter(lambda: stream.read(1024 * 1024), b""):
                digest.update(block)
        entries.append({"path": item.relative_to(ROOT).as_posix(), "bytes": item.stat().st_size,
                        "sha256": digest.hexdigest()})
    return {"path": path.relative_to(ROOT).as_posix(), "files": entries}


def load_vertices() -> tuple[list[tuple], set[int]]:
    geojson = json.loads(ZONES_PATH.read_text(encoding="utf-8"))
    require(geojson.get("type") == "FeatureCollection", "GeoJSON is not a FeatureCollection")
    vertices = []
    ids = set()
    for feature in geojson.get("features", []):
        props = feature.get("properties") or {}
        zone_id = int(props["LocationID"])
        require(zone_id not in ids, f"Duplicate TLC LocationID: {zone_id}")
        ids.add(zone_id)
        if zone_id in SPECIAL_IDS:
            require(feature.get("geometry") is None, f"Special zone {zone_id} unexpectedly has geometry")
            continue
        require(feature.get("geometry") is not None and props.get("has_geometry") is True,
                f"Zone {zone_id} has no valid geometry")
        lon, lat, area = (float(props[key]) for key in ("centroid_lon", "centroid_lat", "area_km2"))
        require(all(math.isfinite(value) for value in (lon, lat, area)) and area > 0,
                f"Invalid centroid or area for zone {zone_id}")
        vertices.append((zone_id, str(props["Zone"]), str(props["Borough"]),
                         props.get("service_zone"), lon, lat, area))
    vertex_ids = {row[0] for row in vertices}
    require(len(ids) == EXPECTED_VERTICES + len(SPECIAL_IDS), f"Unexpected reference size: {len(ids)}")
    require(len(vertices) == EXPECTED_VERTICES and len(vertex_ids) == EXPECTED_VERTICES,
            f"Expected {EXPECTED_VERTICES} unique vertices, got {len(vertices)}")
    require(vertex_ids.isdisjoint(SPECIAL_IDS), "Special zones entered the vertex set")
    require(any(row[0] == 1 and row[2] == "EWR" for row in vertices),
            "EWR/Newark vertex is missing")
    return vertices, vertex_ids


def scalar(df, column: str) -> int:
    value = df.agg(F.sum(F.col(column)).alias("value")).first()["value"]
    return int(value or 0)


def assert_schema(actual: StructType, expected: StructType, label: str) -> None:
    observed = [(field.name, field.dataType.simpleString()) for field in actual.fields]
    required = [(field.name, field.dataType.simpleString()) for field in expected.fields]
    require(observed == required, f"{label} schema mismatch: observed={observed}, required={required}")


def main() -> int:
    started = time.monotonic()
    started_utc = datetime.now(timezone.utc)
    require(pyspark.__version__ == "4.2.1", f"Expected PySpark 4.2.1, got {pyspark.__version__}")
    require(bool(os.environ.get("JAVA_HOME")) and Path(os.environ["JAVA_HOME"]).is_dir(),
            "JAVA_HOME is not a usable directory")
    require(bool(os.environ.get("HADOOP_HOME")) and Path(os.environ["HADOOP_HOME"]).is_dir(),
            "HADOOP_HOME is not a usable directory")
    require(TRIPS_PATH.is_dir() and ZONES_PATH.is_file(), "Required processed sources are missing")
    vertices_data, vertex_ids = load_vertices()
    fingerprints = {"trips": source_fingerprint(TRIPS_PATH), "zones": source_fingerprint(ZONES_PATH)}

    spark = (SparkSession.builder.master("local[2]").appName("SmartMobility-GraphX-6B-export")
             .config("spark.driver.memory", "2g")
             .config("spark.sql.shuffle.partitions", "4")
             .config("spark.default.parallelism", "2")
             .config("spark.ui.enabled", "false")
             .getOrCreate())
    aggregated = None
    run_path = None
    try:
        spark.sparkContext.setLogLevel("WARN")
        conf = spark.sparkContext.getConf()
        require(spark.version == "4.2.1" and spark.sparkContext.master == "local[2]",
                "Spark runtime is not 4.2.1 local[2]")
        require(conf.get("spark.driver.memory") == "2g", "Driver memory is not 2g")
        vertices = spark.createDataFrame(vertices_data, VERTEX_SCHEMA)
        assert_schema(vertices.schema, VERTEX_SCHEMA, "vertices")
        require(vertices.count() == EXPECTED_VERTICES, "Spark vertex count differs from GeoJSON")

        trips = spark.read.parquet(str(TRIPS_PATH)).select(
            F.col("PULocationID").cast("long").alias("src"),
            F.col("DOLocationID").cast("long").alias("dst"),
        )
        assert_schema(trips.schema, StructType([
            StructField("src", LongType(), True), StructField("dst", LongType(), True)]), "source endpoints")
        total_trips = trips.count()
        require(total_trips == EXPECTED_TRIPS,
                f"Cleaned trip total mismatch: observed={total_trips}, expected={EXPECTED_TRIPS}")
        src_inside = F.coalesce(F.col("src").isin(*sorted(vertex_ids)), F.lit(False))
        dst_inside = F.coalesce(F.col("dst").isin(*sorted(vertex_ids)), F.lit(False))
        categorized = trips.withColumn(
            "reason",
            F.when(~src_inside, F.lit("pickup_out_of_graph"))
             .when(~dst_inside, F.lit("destination_out_of_graph"))
             .otherwise(F.lit("eligible")),
        )
        aggregated = (categorized.groupBy("reason", "src", "dst")
                      .agg(F.count(F.lit(1)).cast("long").alias("trip_count"))
                      .persist(StorageLevel.MEMORY_AND_DISK))
        aggregated.count()  # materialize only the small OD aggregate, never the full trip table
        reasons = {row["reason"]: int(row["trip_count"]) for row in
                   aggregated.groupBy("reason").agg(F.sum("trip_count").alias("trip_count")).collect()}
        require(set(reasons) == {"pickup_out_of_graph", "destination_out_of_graph", "eligible"},
                f"Unexpected flow categories: {reasons}")
        outside_pickups = reasons["pickup_out_of_graph"]
        outside_destinations = reasons["destination_out_of_graph"]
        graph_trips = reasons["eligible"]
        require(total_trips == outside_pickups + outside_destinations + graph_trips,
                f"Conservation 1 failed: {total_trips} != {outside_pickups}+{outside_destinations}+{graph_trips}")
        geographic_pickups = graph_trips + outside_destinations
        require(geographic_pickups == EXPECTED_GEOGRAPHIC_PICKUPS,
                f"Conservation 2 failed: observed={geographic_pickups}, expected={EXPECTED_GEOGRAPHIC_PICKUPS}")

        outside_ids = {row["id"] for row in
                       aggregated.filter(F.col("reason") != "eligible")
                       .select(F.when(F.col("reason") == "pickup_out_of_graph", F.col("src"))
                               .otherwise(F.col("dst")).alias("id")).distinct().collect()}
        require(outside_ids == SPECIAL_IDS, f"Unexpected excluded zone IDs: {outside_ids}")
        edges = (aggregated.filter(F.col("reason") == "eligible")
                 .select("src", "dst", "trip_count")
                 .withColumn("is_self_loop", F.col("src") == F.col("dst")))
        excluded = aggregated.filter(F.col("reason") != "eligible").select(
            "reason", "src", "dst", "trip_count")
        assert_schema(edges.schema, EDGE_SCHEMA, "edges")
        assert_schema(excluded.schema, EXCLUDED_SCHEMA, "excluded flows")
        edge_count = edges.count()
        excluded_count = excluded.count()
        require(edge_count == edges.select("src", "dst").distinct().count(), "Duplicate OD edge")
        require(edges.filter(F.col("trip_count") <= 0).count() == 0, "Nonpositive graph weight")
        require(edges.filter(F.col("is_self_loop") != (F.col("src") == F.col("dst"))).count() == 0,
                "Incorrect self-loop flag")
        vertex_keys = F.broadcast(vertices.select(F.col("id").alias("vertex_id")))
        missing_src = edges.join(vertex_keys, edges.src == vertex_keys.vertex_id, "left_anti").count()
        missing_dst = edges.join(vertex_keys, edges.dst == vertex_keys.vertex_id, "left_anti").count()
        require(missing_src == 0 and missing_dst == 0,
                f"Edge endpoints absent from vertices: src={missing_src}, dst={missing_dst}")
        require(scalar(edges, "trip_count") == graph_trips, "Edge weight total differs from conservation count")
        require(scalar(excluded, "trip_count") == outside_pickups + outside_destinations,
                "Excluded weight total differs from conservation count")
        loops = edges.filter(F.col("is_self_loop"))
        loop_edges = loops.count()
        loop_trips = scalar(loops, "trip_count")
        endpoints = {row["id"] for row in edges.select(F.col("src").alias("id"))
                     .union(edges.select(F.col("dst").alias("id"))).distinct().collect()}
        isolated_ids = sorted(vertex_ids - endpoints)

        # Q5 Spark SQL uses the same cleaned trips and geographic pickup perimeter.
        documented = {(237, 236): 29_766, (236, 237): 25_542,
                      (237, 237): 19_584, (236, 236): 18_032,
                      (132, 265): 6_520, (138, 265): 1_799}
        samples = {(row["src"], row["dst"]): int(row["trip_count"]) for row in
                   aggregated.filter(F.col("src").isin(237, 236, 132, 138)
                                     & F.col("dst").isin(236, 237, 265))
                   .select("src", "dst", "trip_count").collect()}
        sample_checks = [
            {"src": src, "dst": dst, "observed": samples.get((src, dst), 0),
             "documented": expected, "match": samples.get((src, dst), 0) == expected}
            for (src, dst), expected in documented.items()
        ]
        require(all(item["match"] for item in sample_checks),
                f"Documented OD sample mismatch: {sample_checks}")

        run_id = started_utc.strftime("%Y%m%dT%H%M%SZ") + "-" + uuid.uuid4().hex[:8]
        run_path = OUTPUT_BASE / run_id
        run_path.mkdir(parents=True, exist_ok=False)
        destinations = {"vertices": run_path / "vertices.parquet",
                        "edges_od": run_path / "edges_od.parquet",
                        "excluded_flows": run_path / "excluded_flows.parquet"}
        vertices.coalesce(1).write.mode("errorifexists").option("compression", "snappy").parquet(str(destinations["vertices"]))
        edges.coalesce(1).write.mode("errorifexists").option("compression", "snappy").parquet(str(destinations["edges_od"]))
        excluded.coalesce(1).write.mode("errorifexists").option("compression", "snappy").parquet(str(destinations["excluded_flows"]))

        read_vertices = spark.read.parquet(str(destinations["vertices"]))
        read_edges = spark.read.parquet(str(destinations["edges_od"]))
        read_excluded = spark.read.parquet(str(destinations["excluded_flows"]))
        for label, frame, schema in (("vertices", read_vertices, VERTEX_SCHEMA),
                                     ("edges", read_edges, EDGE_SCHEMA),
                                     ("excluded", read_excluded, EXCLUDED_SCHEMA)):
            assert_schema(frame.schema, schema, label + " reread")
        require(read_vertices.count() == EXPECTED_VERTICES, "Reread vertex count mismatch")
        require(read_edges.count() == edge_count, "Reread edge count mismatch")
        require(read_excluded.count() == excluded_count, "Reread excluded flow count mismatch")
        require(scalar(read_edges, "trip_count") == graph_trips, "Reread edge weight mismatch")
        require(scalar(read_excluded, "trip_count") == outside_pickups + outside_destinations,
                "Reread excluded weight mismatch")
        reread_reasons = {row["reason"]: int(row["count"]) for row in
                          read_excluded.groupBy("reason").agg(F.sum("trip_count").alias("count")).collect()}
        require(reread_reasons == {"pickup_out_of_graph": outside_pickups,
                                   "destination_out_of_graph": outside_destinations},
                f"Reread excluded categories mismatch: {reread_reasons}")

        manifest = {
            "status": "validated", "phase": "6B", "period": "2026-10", "run_id": run_id,
            "started_utc": started_utc.isoformat(),
            "completed_utc": datetime.now(timezone.utc).isoformat(),
            "duration_seconds": round(time.monotonic() - started, 3),
            "environment": {"python": sys.version.split()[0], "python_executable": sys.executable,
                            "pyspark": pyspark.__version__, "spark": spark.version,
                            "java": spark.sparkContext._jvm.java.lang.System.getProperty("java.version"),
                            "master": spark.sparkContext.master, "driver_memory": conf.get("spark.driver.memory"),
                            "shuffle_partitions": spark.conf.get("spark.sql.shuffle.partitions"),
                            "hadoop_home": os.environ["HADOOP_HOME"]},
            "scope": {"vertex_rule": "GeoJSON zones with valid geometry; includes EWR, excludes 264/265",
                      "edge_rule": "Directed OD pairs with both endpoints in vertex set; self loops retained",
                      "excluded_rule": "Pickup outside graph takes precedence; otherwise destination outside graph"},
            "sources": fingerprints,
            "counts": {"vertices": EXPECTED_VERTICES, "edges": edge_count,
                       "excluded_od_rows": excluded_count, "cleaned_trips": total_trips,
                       "pickup_out_of_graph": outside_pickups,
                       "destination_out_of_graph": outside_destinations,
                       "graph_eligible_trips": graph_trips,
                       "geographic_pickups": geographic_pickups,
                       "self_loop_edges": loop_edges, "self_loop_trips": loop_trips,
                       "isolated_vertices": len(isolated_ids), "isolated_vertex_ids": isolated_ids},
            "checks": {"unique_vertex_ids": True, "special_zones_excluded": True,
                       "edge_endpoints_in_vertices": True, "unique_od_pairs": True,
                       "positive_long_weights": True, "self_loop_flags": True,
                       "conservation_cleaned_trips": True, "conservation_geographic_pickups": True,
                       "parquet_reread": True, "documented_od_samples": sample_checks},
            "outputs": {key: value.relative_to(ROOT).as_posix() for key, value in destinations.items()},
        }
        manifest_path = run_path / "run_manifest.json"
        with manifest_path.open("x", encoding="utf-8") as stream:
            json.dump(manifest, stream, ensure_ascii=False, indent=2)
            stream.write("\n")
        require(json.loads(manifest_path.read_text(encoding="utf-8"))["counts"] == manifest["counts"],
                "Manifest reread mismatch")
        print("GRAPH_EXPORT_6B_PASS " + json.dumps({"run_path": str(run_path),
                                               "counts": manifest["counts"],
                                               "duration_seconds": manifest["duration_seconds"]}))
        return 0
    finally:
        if aggregated is not None:
            aggregated.unpersist(blocking=False)
        spark.stop()


if __name__ == "__main__":
    try:
        raise SystemExit(main())
    except Exception as error:
        print(f"GRAPH_EXPORT_6B_FAIL {type(error).__name__}: {error}", file=sys.stderr)
        raise SystemExit(1)
