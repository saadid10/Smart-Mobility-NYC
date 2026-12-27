"""Rejeu 7B : Structured Streaming réel, état complet et snapshots idempotents."""

from __future__ import annotations

import argparse
from collections import Counter
from datetime import datetime, timezone
import json
import os
from pathlib import Path
import sys
import time
import uuid

import pyarrow as pa
import pyarrow.parquet as pq
from pyspark.sql import SparkSession, functions as F, types as T


SOURCE = Path("data/streaming_replay/step7A_oct01_oct02")
RUNS = Path("data/streaming_replay/structured_streaming")
SCHEMA = T.StructType([
    T.StructField("tpep_pickup_datetime", T.TimestampNTZType(), True),
    T.StructField("pickup_date", T.DateType(), True),
    T.StructField("pickup_hour", T.TimestampNTZType(), True),
    T.StructField("pickup_hour_of_day", T.IntegerType(), True),
    T.StructField("PULocationID", T.IntegerType(), True),
    T.StructField("DOLocationID", T.IntegerType(), True),
    T.StructField("is_valid_nyc_pu", T.BooleanType(), True),
])


def put_json(path: Path, value: dict) -> None:
    temp = path.with_name(path.name + f".tmp-{uuid.uuid4().hex}")
    temp.write_text(json.dumps(value, ensure_ascii=False, indent=2, default=str) + "\n", encoding="utf-8")
    os.replace(temp, path)


def committed(run: Path) -> list[Path]:
    return sorted((run / "snapshots").glob("batch-*/summary.json"))


def latest_summary(run: Path) -> dict | None:
    summaries = committed(run)
    return json.loads(summaries[-1].read_text(encoding="utf-8")) if summaries else None


def publish(source: Path, target: Path) -> None:
    """Matérialiser une copie physique microsecondes hors input, puis la publier."""
    if target.exists():
        return
    staging = target.parent.parent / "staging" / target.name
    staging.parent.mkdir(parents=True, exist_ok=True)
    if staging.exists():
        staging.unlink()
    table = pq.read_table(source)
    # Arrow a écrit pickup_hour en nanosecondes en 7A. Spark lit la copie us.
    table = table.set_column(2, "pickup_hour", table.column("pickup_hour").cast(pa.timestamp("us")))
    pq.write_table(table, staging, compression="snappy", coerce_timestamps="us")
    if pq.ParquetFile(staging).metadata.num_rows != pq.ParquetFile(source).metadata.num_rows:
        raise AssertionError(f"Copie incomplète : {source}")
    os.replace(staging, target)


def reference(source_files: list[Path]) -> Counter:
    result = Counter()
    for path in source_files:
        for row in pq.read_table(path, columns=["PULocationID", "pickup_date", "pickup_hour_of_day", "is_valid_nyc_pu"]).to_pylist():
            result[(row["PULocationID"], str(row["pickup_date"]), row["pickup_hour_of_day"], row["is_valid_nyc_pu"])] += 1
    return result


def verify(run: Path, source_files: list[Path], expected: dict) -> dict:
    summaries = [json.loads(p.read_text(encoding="utf-8")) for p in committed(run)]
    if len(summaries) < 2:
        raise AssertionError("Moins de deux micro-batches observés")
    ids = [s["batch_id"] for s in summaries]
    if ids != list(range(len(ids))):
        raise AssertionError(f"IDs de batch discontinus : {ids}")
    if [s["delta_events"] for s in summaries] != [f["rows"] for f in expected["files"]]:
        raise AssertionError("Un fichier n'a pas produit exactement un micro-batch")
    final = summaries[-1]
    expected_totals = (expected["prepared_rows"], expected["prepared_eligible"], expected["prepared_special"])
    if (final["total_events"], final["eligible"], final["special"]) != expected_totals:
        raise AssertionError(f"Conservation incorrecte : {final}")
    if len(list((run / "input").glob("batch-*.parquet"))) != len(source_files):
        raise AssertionError("Fichiers d'entrée manquants")
    if not list((run / "checkpoint" / "offsets").glob("*")) or not list((run / "checkpoint" / "commits").glob("*")):
        raise AssertionError("Checkpoint sans offsets ou commits")
    snapshot = Path(final["snapshot_path"])
    actual = Counter()
    for row in pq.read_table(snapshot).to_pylist():
        key = (row["PULocationID"], str(row["pickup_date"]), row["pickup_hour_of_day"], row["is_valid_nyc_pu"])
        actual[key] += row["pickup_count"]
    wanted = reference(source_files)
    if actual != wanted:
        raise AssertionError(f"Agrégat streaming différent du batch : {actual - wanted}; {wanted - actual}")
    if sum(v for k, v in actual.items() if k[3]) != expected["prepared_eligible"]:
        raise AssertionError("Somme des pickups géographiques incorrecte")
    for projection in (lambda k: k[0], lambda k: (k[1], k[2]), lambda k: (k[0], k[1], k[2])):
        left, right = Counter(), Counter()
        for key, value in actual.items():
            left[projection(key)] += value
        for key, value in wanted.items():
            right[projection(key)] += value
        if left != right:
            raise AssertionError("Écart dans une projection zone / heure / zone-heure")
    comparison = {"source_files": len(source_files), "batch_total": sum(wanted.values()),
                  "stream_total": sum(actual.values()), "eligible": expected["prepared_eligible"],
                  "special": expected["prepared_special"], "detailed_cells": len(actual),
                  "zone_hour_cells": len({(k[0], k[1], k[2]) for k in actual if k[3]}),
                  "zone_comparison": "identical", "hour_comparison": "identical",
                  "zone_hour_comparison": "identical", "full_cell_comparison": "identical"}
    put_json(run / "batch_comparison.json", comparison)
    return {"micro_batches": len(summaries), "events": final["total_events"],
            "eligible": final["eligible"], "special": final["special"],
            "aggregate_cells": len(actual), "pickup_sum": sum(v for k, v in actual.items() if k[3]),
            "checkpoint": str(run / "checkpoint"), "snapshot": str(snapshot),
            "batch_comparison": "identical", "comparison_path": str(run / "batch_comparison.json")}


def main() -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument("--run-dir", type=Path, help="Reprendre ce run ; absent = nouveau run")
    parser.add_argument("--source-dir", type=Path, help="Rejeu source ; par défaut échantillon 7A")
    parser.add_argument("--stop-after", type=int, help="Arrêt contrôlé après N fichiers, pour 7C")
    args = parser.parse_args()
    new_run = args.run_dir is None
    if args.stop_after is not None and (not new_run or args.stop_after < 1):
        raise ValueError("--stop-after exige un nouveau run et N >= 1")
    run = args.run_dir or RUNS / (datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%SZ") + "-" + uuid.uuid4().hex[:8])
    run = run.resolve()
    if new_run:
        source_dir = (args.source_dir or SOURCE).resolve()
    else:
        if not (run / "session.json").is_file() or not (run / "checkpoint").is_dir():
            raise ValueError("Run ou checkpoint introuvable")
        session = json.loads((run / "session.json").read_text(encoding="utf-8"))
        source_dir = Path(session["source"]).resolve()
        if args.source_dir is not None and args.source_dir.resolve() != source_dir:
            raise ValueError("La source demandée diffère de celle du checkpoint")
    source_manifest = json.loads((source_dir / "manifest.json").read_text(encoding="utf-8"))
    source_files = [source_dir / f["file"] for f in source_manifest["files"]]
    if any(not p.is_file() for p in source_files):
        raise FileNotFoundError("Un fichier de rejeu manque")
    if args.stop_after is not None and args.stop_after >= len(source_files):
        raise ValueError("--stop-after doit laisser au moins un fichier pour la reprise")
    if new_run:
        if run.exists():
            raise FileExistsError(run)
        for part in ("input", "staging", "snapshots", "checkpoint", "progress", "arrivals"):
            (run / part).mkdir(parents=True)
        put_json(run / "session.json", {"run_id": run.name, "source": str(source_dir),
                 "files": [p.name for p in source_files], "status": "running",
                 "started_utc": datetime.now(timezone.utc).isoformat(),
                 "master": "local[2]", "driver_memory": "2g", "shuffle_partitions": 4,
                 "trigger": "2 seconds", "maxFilesPerTrigger": 1,
                 "mode": "complete + foreachBatch atomic snapshots", "watermark": None,
                 "event_time": "tpep_pickup_datetime timestamp_ntz, civil NYC"})
    else:
        if session["files"] != [p.name for p in source_files]:
            raise ValueError("Le manifeste source du run a changé")

    os.environ["PYSPARK_PYTHON"] = sys.executable
    os.environ["PYSPARK_DRIVER_PYTHON"] = sys.executable
    start = time.perf_counter()
    spark = (SparkSession.builder.appName("SmartMobilityStep7B")
             .master("local[2]")
             .config("spark.driver.memory", "2g")
             .config("spark.sql.shuffle.partitions", "4")
             .config("spark.sql.session.timeZone", "UTC")
             .config("spark.sql.parquet.outputTimestampType", "TIMESTAMP_MICROS")
             .config("spark.ui.enabled", "false")
             .config("spark.ui.showConsoleProgress", "false")
             .getOrCreate())
    spark.sparkContext.setLogLevel("WARN")
    query = None
    try:
        stream = (spark.readStream.schema(SCHEMA).option("maxFilesPerTrigger", 1)
                  .parquet(str(run / "input")))
        # Validation des colonnes temporelles sans retirer de lignes en silence.
        stream = stream.withColumn(
            "time_ok", (F.to_date("tpep_pickup_datetime") == F.col("pickup_date"))
            & (F.hour("tpep_pickup_datetime") == F.col("pickup_hour_of_day")))
        grouped = stream.groupBy("PULocationID", "pickup_date", "pickup_hour_of_day",
                                  "is_valid_nyc_pu", "time_ok").agg(F.count("*").alias("pickup_count"))

        def save_snapshot(df, batch_id: int) -> None:
            final_dir = run / "snapshots" / f"batch-{batch_id:03d}"
            if (final_dir / "summary.json").is_file():
                return  # Retry du même batch après commit de sortie, avant commit du checkpoint.
            if final_dir.exists():
                raise RuntimeError(f"Snapshot incomplet : {final_dir}")
            stage = run / "snapshots" / f".stage-{batch_id:03d}-{uuid.uuid4().hex}"
            stage.mkdir()
            df.persist()
            try:
                counts = df.agg(
                    F.sum("pickup_count").alias("events"),
                    F.sum(F.when(F.col("is_valid_nyc_pu"), F.col("pickup_count")).otherwise(0)).alias("eligible"),
                    F.sum(F.when(~F.col("is_valid_nyc_pu"), F.col("pickup_count")).otherwise(0)).alias("special"),
                    F.sum(F.when(~F.col("time_ok"), F.col("pickup_count")).otherwise(0)).alias("bad_time"),
                    F.count("*").alias("cells"),
                ).first()
                if counts is None or not counts["events"] or counts["bad_time"]:
                    raise AssertionError(f"Batch vide ou heure incohérente : {counts}")
                previous = latest_summary(run)
                total = int(counts["events"])
                prior = previous["total_events"] if previous else 0
                if total <= prior:
                    raise AssertionError("Compteur cumulé non croissant")
                df.drop("time_ok").coalesce(1).write.mode("errorifexists").parquet(str(stage / "aggregates.parquet"))
                summary = {"batch_id": int(batch_id), "total_events": total,
                           "delta_events": total - prior, "eligible": int(counts["eligible"]),
                           "special": int(counts["special"]), "bad_time": int(counts["bad_time"]),
                           "cells": int(counts["cells"]),
                           "snapshot_path": str(final_dir / "aggregates.parquet"),
                           "committed_utc": datetime.now(timezone.utc).isoformat()}
                put_json(stage / "summary.json", summary)
                os.replace(stage, final_dir)
                print("MICRO_BATCH " + json.dumps(summary, ensure_ascii=False), flush=True)
            finally:
                df.unpersist()

        query = (grouped.writeStream.outputMode("complete").foreachBatch(save_snapshot)
                 .option("checkpointLocation", str(run / "checkpoint"))
                 .trigger(processingTime="2 seconds").start())
        # Un seul processus Spark ; le conducteur publie un fichier, puis attend son traitement.
        selected_files = source_files[:args.stop_after] if args.stop_after else source_files
        for source in selected_files:
            was_present = (run / "input" / source.name).exists()
            publish(source, run / "input" / source.name)
            if not was_present and (run / "arrivals").is_dir():
                put_json(run / "arrivals" / (source.stem + ".json"),
                         {"file": source.name, "published_utc": datetime.now(timezone.utc).isoformat()})
            query.processAllAvailable()
            if query.exception() is not None:
                raise RuntimeError(str(query.exception()))
            if (run / "progress").is_dir():
                for progress in query.recentProgress:
                    if progress.get("numInputRows", 0) <= 0:
                        continue
                    progress_path = run / "progress" / f"batch-{int(progress['batchId']):03d}.json"
                    if progress_path.exists():
                        continue
                    memory = {"python_rss_mb": None, "spark_children_rss_mb": None}
                    try:
                        import psutil
                        own = psutil.Process(os.getpid())
                        memory["python_rss_mb"] = round(own.memory_info().rss / 1048576, 2)
                        memory["spark_children_rss_mb"] = round(
                            sum(child.memory_info().rss for child in own.children(recursive=True)) / 1048576, 2)
                    except Exception:
                        pass
                    put_json(progress_path, {"batch_id": int(progress["batchId"]),
                             "num_input_rows": int(progress["numInputRows"]),
                             "duration_ms": progress.get("durationMs", {}),
                             "input_rows_per_second": progress.get("inputRowsPerSecond"),
                             "processed_rows_per_second": progress.get("processedRowsPerSecond"),
                             "observed_memory": memory})
        query.stop()
        if query.isActive:
            raise RuntimeError("La requête streaming est encore active après stop()")
        print("STREAM_STOPPED", flush=True)
        query = None
        if args.stop_after is not None:
            partial = latest_summary(run)
            if partial is None or partial["batch_id"] + 1 != args.stop_after:
                raise AssertionError("Arrêt partiel : nombre de batches inattendu")
            session = json.loads((run / "session.json").read_text(encoding="utf-8"))
            session["status"] = "paused"
            session["paused_after_files"] = args.stop_after
            put_json(run / "session.json", session)
            print("PAUSED_RESULT " + json.dumps({"run_dir": str(run),
                  "batches": args.stop_after, "events": partial["total_events"]}), flush=True)
            return 0
        result = verify(run, source_files, source_manifest)
        result["elapsed_seconds"] = round(time.perf_counter() - start, 3)
        result["status"] = "final"
        put_json(run / "result_manifest.json", result)
        session = json.loads((run / "session.json").read_text(encoding="utf-8"))
        session["status"] = "final"
        session["finished_utc"] = datetime.now(timezone.utc).isoformat()
        put_json(run / "session.json", session)
        print("RUN_RESULT " + json.dumps({"run_dir": str(run), **result}, ensure_ascii=False), flush=True)
        return 0
    finally:
        try:
            if query is not None:
                query.stop()
                if query.isActive:
                    raise RuntimeError("La requête streaming est encore active après stop()")
                print("STREAM_STOPPED", flush=True)
        finally:
            spark.stop()
            print("SPARK_STOPPED", flush=True)


if __name__ == "__main__":
    try:
        raise SystemExit(main())
    except Exception as exc:
        print(f"7B FAILED: {exc}", file=sys.stderr)
        raise
