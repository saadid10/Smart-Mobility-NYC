"""8E: evaluate frozen Colab PipelineModels; no fit, no model selection."""
from __future__ import annotations

import hashlib
import json
import math
import os
from pathlib import Path
import sys
import time

from pyspark.ml import PipelineModel
from pyspark.sql import SparkSession, functions as F

ROOT = Path(__file__).resolve().parent.parent
FEATURES = ROOT / "data/processed/demand_features_2026_seasons_v1.parquet"
MODELS = ROOT / "data/processed/step8d_colab_v1/pipelines"
PREVIOUS = ROOT / "data/processed/step8d_colab_v1/experiment_manifest.json"
FREEZE = ROOT / "data/processed/step8e_v1/protocol_frozen.json"
OUT = FREEZE.parent
NAMES = ("april_LR", "april_RF", "april_GBT", "jan_apr_LR", "jan_apr_RF", "jan_apr_GBT")
SELECTION = "jan_apr_LR"
NUMERIC = ("area_km2", "zone_cum_mean", "hour_num", "dow_num", "hour_sin", "hour_cos",
           "dow_sin", "dow_cos", "is_weekend_num", "lag_1h", "lag_2h", "lag_24h",
           "lag_168h", "rolling_mean_3h", "rolling_mean_24h")


def sha256(path):
    digest = hashlib.sha256()
    with Path(path).open("rb") as fh:
        for block in iter(lambda: fh.read(1024 * 1024), b""):
            digest.update(block)
    return digest.hexdigest()


def clip(value):
    return max(0.0, value)


def score_pairs(pairs):
    """Pure metric helper for targeted tests; Spark uses the same formulas."""
    if not pairs:
        raise ValueError("No observations")
    n = len(pairs)
    err = [p - y for y, p in pairs]
    mean_y = sum(y for y, _ in pairs) / n
    sst = sum((y - mean_y) ** 2 for y, _ in pairs)
    return {"n": n, "mae": sum(abs(e) for e in err) / n,
            "rmse": math.sqrt(sum(e * e for e in err) / n),
            "r2": 1 - sum(e * e for e in err) / sst if sst else None,
            "bias": sum(err) / n, "negative_count": sum(p < 0 for _, p in pairs)}


def split_filter(df, split, name):
    month = F.col("month")
    stamp = F.col("pickup_hour")
    if split == "train":
        april = month.eqNullSafe(4) & (stamp >= F.lit("2026-04-08 00:00:00")) & (stamp < F.lit("2026-05-01 00:00:00"))
        january = month.eqNullSafe(1) & (stamp >= F.lit("2026-01-08 00:00:00")) & (stamp < F.lit("2026-02-01 00:00:00"))
        condition = april if name.startswith("april_") else (january | april)
    elif split == "validation":
        condition = (month == 7) & (stamp >= F.lit("2026-07-08 00:00:00")) & (stamp < F.lit("2026-07-20 00:00:00"))
    elif split == "test":
        condition = (month == 7) & (stamp >= F.lit("2026-07-20 00:00:00")) & (stamp < F.lit("2026-08-01 00:00:00"))
    else:
        raise ValueError(split)
    return df.where((F.col("year") == 2026) & condition)


def spark_metrics(df, prediction_col):
    error = F.col(prediction_col) - F.col("label")
    row = df.agg(F.count("*").alias("n"), F.avg(F.abs(error)).alias("mae"),
                 F.sqrt(F.avg(F.pow(error, 2))).alias("rmse"), F.avg(error).alias("bias"),
                 F.sum(F.pow(error, 2)).alias("sse"), F.sum("label").alias("sy"),
                 F.sum(F.pow(F.col("label"), 2)).alias("sy2")).first()
    n = int(row["n"])
    sst = float(row["sy2"]) - float(row["sy"]) ** 2 / n
    return {"n": n, "mae": float(row["mae"]), "rmse": float(row["rmse"]),
            "r2": 1 - float(row["sse"]) / sst if sst else None, "bias": float(row["bias"])}


def score_file(spark, path, expected):
    df = spark.read.parquet(str(path))
    checks = df.agg(F.count("*").alias("n"),
        F.countDistinct(F.struct("PULocationID", "civil_hour_id")).alias("keys"),
        F.min("pickup_hour").alias("first"), F.max("pickup_hour").alias("last"),
        F.sum(F.when(F.col("prediction") < 0, 1).otherwise(0)).alias("negative")).first()
    if checks["n"] != expected or checks["keys"] != expected:
        raise RuntimeError(f"Counts/keys invalid: {path}")
    raw = spark_metrics(df, "prediction")
    corrected = spark_metrics(df, "prediction_clipped")
    negatives = int(checks["negative"])
    return {"raw": raw, "clipped": corrected, "negative_count": negatives,
            "negative_fraction": negatives / expected, "first": str(checks["first"]),
            "last": str(checks["last"])}


def save_json(path, value):
    temporary = path.with_suffix(path.suffix + ".tmp")
    temporary.write_text(json.dumps(value, ensure_ascii=False, indent=2) + "\n", encoding="utf-8")
    temporary.replace(path)


def main():
    frozen = json.loads(FREEZE.read_text(encoding="utf-8-sig"))
    prior = json.loads(PREVIOUS.read_text(encoding="utf-8"))
    if frozen["selected_model"] != SELECTION or not frozen["no_refit"] or not frozen["no_model_reselection_on_test"]:
        raise RuntimeError("Protocole non figé")
    if sha256(ROOT / "data/processed/step8c_manifest_v1.json") != frozen["source_8c_manifest_sha256"]:
        raise RuntimeError("Features 8C modifiées")
    imported = json.loads((MODELS.parent / "import_manifest.json").read_text(encoding="utf-8-sig"))
    expected_sha = {p["name"]: p["checkpoint_zip_sha256"] for p in frozen["pipelines"]}
    for item in imported["checkpoints"]:
        if expected_sha[item["name"]] != sha256(MODELS.parent / "checkpoints" / (item["name"] + ".zip")):
            raise RuntimeError(f"Pipeline modifié: {item['name']}")
    os.environ.setdefault("PYSPARK_PYTHON", sys.executable)
    os.environ.setdefault("PYSPARK_DRIVER_PYTHON", sys.executable)
    spark = (SparkSession.builder.appName("Step8E_FrozenEvaluation").master("local[2]")
             .config("spark.driver.memory", "2g").config("spark.sql.shuffle.partitions", "4")
             .config("spark.sql.session.timeZone", "UTC")
             .config("spark.sql.timestampType", "TIMESTAMP_NTZ")
             .config("spark.ui.enabled", "false").getOrCreate())
    spark.sparkContext.setLogLevel("WARN")
    try:
        source = spark.read.parquet(str(FEATURES))
        if any(c not in source.columns for c in NUMERIC + ("Borough", "service_zone", "label", "pickup_hour")):
            raise RuntimeError("Schéma de features incomplet")
        results_path = OUT / "metrics.json"
        results = json.loads(results_path.read_text(encoding="utf-8")) if results_path.exists() else {"models": {}, "baselines": {}}
        if "models" not in results or "baselines" not in results:
            raise RuntimeError("8E est déjà finalisée dans ce dossier versionné ; aucun écrasement")
        for name in NAMES:
            model = PipelineModel.load(str(MODELS / name / "PipelineModel"))
            if len(model.stages) != 5:
                raise RuntimeError(f"Pipeline incomplet: {name}")
            results["models"].setdefault(name, {})
            for split in ("train", "validation", "test"):
                if split in results["models"][name]:
                    continue
                subset = split_filter(source, split, name)
                expected = (145176 if name.startswith("april_") else 296664) if split == "train" else 75744
                target = OUT / "predictions" / name / split
                if target.exists():
                    raise RuntimeError(f"Sortie sans métriques, revue manuelle: {target}")
                target.parent.mkdir(parents=True, exist_ok=True)
                started = time.monotonic()
                predictions = model.transform(subset).select("PULocationID", "Borough", "service_zone", "pickup_hour",
                    "pickup_date", "civil_hour_id", "hour", "day_of_week", "is_weekend", "label", "prediction")
                predictions = predictions.withColumn("prediction_clipped", F.greatest(F.lit(0.0), F.col("prediction")))
                predictions.coalesce(2).write.mode("errorifexists").parquet(str(target))
                elapsed = time.monotonic() - started  # inference + Parquet materialization, not pure CPU time
                record = score_file(spark, target, expected)
                record["inference_and_write_seconds"] = round(elapsed, 2)
                if split == "validation":
                    old = prior["models"][name]["validation"]
                    for key in ("mae", "rmse", "r2", "bias"):
                        if abs(record["raw"][key] - old[key]) > 1e-6:
                            raise RuntimeError(f"Validation 8D différente: {name} {key}")
                results["models"][name][split] = record
                save_json(results_path, results)
                print(f"DONE {name} {split} n={record['raw']['n']} RMSE={record['raw']['rmse']:.4f}", flush=True)
            del model
            spark.catalog.clearCache()
        for split in ("validation", "test"):
            if split in results["baselines"]:
                continue
            subset = split_filter(source, split, SELECTION)
            results["baselines"][split] = {}
            for name, col in (("lag24", "lag_24h"), ("lag168", "lag_168h")):
                baseline = subset.select("label", F.col(col).alias("prediction"))
                baseline = baseline.withColumn("prediction_clipped", F.greatest(F.lit(0.0), F.col("prediction")))
                results["baselines"][split][name] = {"raw": spark_metrics(baseline, "prediction"),
                                                       "clipped": spark_metrics(baseline, "prediction_clipped")}
            save_json(results_path, results)
        print("8E_EVALUATION_COMPLETE", flush=True)
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
