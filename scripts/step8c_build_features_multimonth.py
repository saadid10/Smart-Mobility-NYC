"""8C: seasonal hourly grids and causal features, with no model fitting."""
from __future__ import annotations

import argparse
from datetime import datetime, timezone
import hashlib
import json
import math
import os
from pathlib import Path
import shutil
import sys
import time

import geopandas as gpd
import pyarrow.parquet as pq
from pyspark.sql import SparkSession, Window, functions as F
from pyspark.sql.types import TimestampNTZType

ROOT = Path(__file__).resolve().parent.parent
CLEAN = ROOT / "data/processed/yellow_taxi_clean_2026_seasons_v1.parquet"
SOURCE_MANIFEST = CLEAN / "_step8b_manifest.json"
GEO = ROOT / "data/processed/taxi_zones_4326.geojson"
HISTORIC_OCT = ROOT / "data/processed/hourly_demand.parquet"
GRID = ROOT / "data/processed/hourly_demand_2026_seasons_v1.parquet"
FEATURES = ROOT / "data/processed/demand_features_2026_seasons_v1.parquet"
MANIFEST = ROOT / "data/processed/step8c_manifest_v1.json"
REPORT = ROOT / "docs/step8C_feature_engineering_report.md"
README = ROOT / "README.md"
MONTHS = ("2026-01", "2026-04", "2026-07", "2026-10")
EXPECTED_GRID = {"2026-01": 195672, "2026-04": 189360, "2026-07": 195672, "2026-10": 195672}
EXPECTED_FEATURES = {m: n - 263 * 168 for m, n in EXPECTED_GRID.items()}
ML_COLUMNS = ("PULocationID_str", "Borough", "service_zone", "area_km2", "hour_num", "dow_num",
              "hour_sin", "hour_cos", "dow_sin", "dow_cos", "is_weekend_num", "lag_1h", "lag_2h",
              "lag_24h", "lag_168h", "rolling_mean_3h", "rolling_mean_24h", "zone_cum_mean")


def sha256(path):
    digest = hashlib.sha256()
    with path.open("rb") as fh:
        for block in iter(lambda: fh.read(1024 * 1024), b""):
            digest.update(block)
    return digest.hexdigest()


def facts(path):
    parts = sorted(path.glob("part-*.parquet"))
    if not parts:
        raise RuntimeError(f"Parquet vide : {path}")
    return {"rows": sum(pq.ParquetFile(p).metadata.num_rows for p in parts),
            "bytes": sum(p.stat().st_size for p in parts),
            "schema": str(pq.ParquetFile(parts[0]).schema_arrow),
            "parts": [{"name": p.name, "bytes": p.stat().st_size, "sha256": sha256(p)} for p in parts]}


def month_path(root, month):
    return root / "year=2026" / f"month={int(month[-2:])}"


def zones(spark):
    gdf = gpd.read_file(GEO)
    small = gdf.loc[gdf["has_geometry"] & ~gdf["is_special_zone"],
                    ["LocationID", "Borough", "Zone", "service_zone", "area_km2"]].copy()
    small["LocationID"] = small["LocationID"].astype(int)
    if len(small) != 263 or small["LocationID"].nunique() != 263 or small.isna().any().any():
        raise RuntimeError("Référentiel géographique incompatible")
    return spark.createDataFrame(small).withColumnRenamed("LocationID", "PULocationID")


def hours(spark, month):
    year, number = map(int, month.split("-"))
    start = datetime(year, number, 1)
    end = datetime(year + (number == 12), number % 12 + 1, 1)
    # Civil wall-clock hours in these four months. No missing-month generation.
    return spark.sql(f"SELECT explode(sequence(TIMESTAMP '{start:%Y-%m-%d %H:%M:%S}', "
                     f"TIMESTAMP '{end:%Y-%m-%d %H:%M:%S}' - INTERVAL 1 HOUR, "
                     "INTERVAL 1 HOUR)) AS pickup_hour")


def build_grid(spark, clean, geo, month):
    """Reuse step-3 geographic scope and observed pickup counting."""
    observed = (clean.where(F.col("is_valid_nyc_pu"))
                .groupBy("PULocationID", F.date_trunc("hour", "tpep_pickup_datetime").alias("pickup_hour"))
                .agg(F.count("*").alias("pickup_count")))
    active = observed.select("PULocationID").distinct().withColumn("is_active_zone", F.lit(True))
    area = geo.join(F.broadcast(active), "PULocationID", "left").fillna({"is_active_zone": False})
    grid = (area.crossJoin(F.broadcast(hours(spark, month)))
            .join(observed, ["PULocationID", "pickup_hour"], "left")
            .withColumn("pickup_count", F.coalesce("pickup_count", F.lit(0)).cast("long"))
            .withColumn("pickup_date", F.to_date("pickup_hour"))
            .withColumn("hour", F.hour("pickup_hour"))
            .withColumn("day_of_week", ((F.dayofweek("pickup_hour") + 5) % 7) + 1)
            .withColumn("is_weekend", F.col("day_of_week") >= 6)
            .withColumn("civil_hour_id", F.date_format("pickup_hour", "yyyy-MM-dd'T'HH"))
            .withColumn("year", F.year("pickup_hour"))
            .withColumn("month", F.month("pickup_hour")))
    return grid


def build_features(grid):
    """Step-5 causal formulas, partitioned by zone AND source month."""
    w = Window.partitionBy("PULocationID", "year", "month").orderBy("pickup_hour")
    f = (grid.withColumn("period_hour_index", F.row_number().over(w) - 1)
         .withColumn("PULocationID_str", F.col("PULocationID").cast("string"))
         .withColumn("lag_1h", F.lag("pickup_count", 1).over(w).cast("double"))
         .withColumn("lag_2h", F.lag("pickup_count", 2).over(w).cast("double"))
         .withColumn("lag_24h", F.lag("pickup_count", 24).over(w).cast("double"))
         .withColumn("lag_168h", F.lag("pickup_count", 168).over(w).cast("double"))
         .withColumn("rolling_mean_3h", F.avg("pickup_count").over(w.rowsBetween(-3, -1)).cast("double"))
         .withColumn("rolling_mean_24h", F.avg("pickup_count").over(w.rowsBetween(-24, -1)).cast("double"))
         .withColumn("zone_cum_mean", F.avg("pickup_count").over(w.rowsBetween(Window.unboundedPreceding, -1)).cast("double"))
         .withColumn("hour_sin", F.sin(F.lit(2.0 * math.pi) * F.col("hour") / F.lit(24.0)))
         .withColumn("hour_cos", F.cos(F.lit(2.0 * math.pi) * F.col("hour") / F.lit(24.0)))
         .withColumn("dow_sin", F.sin(F.lit(2.0 * math.pi) * (F.col("day_of_week") - 1) / F.lit(7.0)))
         .withColumn("dow_cos", F.cos(F.lit(2.0 * math.pi) * (F.col("day_of_week") - 1) / F.lit(7.0)))
         .withColumn("is_weekend_num", F.col("is_weekend").cast("double"))
         .withColumn("hour_num", F.col("hour").cast("double"))
         .withColumn("dow_num", F.col("day_of_week").cast("double"))
         .withColumn("label", F.col("pickup_count").cast("double"))
         .withColumn("season", F.when(F.col("month") == 1, "winter")
                     .when(F.col("month") == 4, "spring").when(F.col("month") == 7, "summer")
                     .otherwise("autumn")))
    return f


def metrics(df):
    row = df.agg(F.count("*").alias("rows"), F.countDistinct("PULocationID").alias("zones"),
                 F.countDistinct("civil_hour_id").alias("hours"), F.sum("pickup_count").alias("pickups"),
                 F.sum(F.when(F.col("pickup_count") == 0, 1).otherwise(0)).alias("zero_demand"),
                 F.sum(F.when(F.col("Borough").isNull() | F.col("service_zone").isNull() | F.col("area_km2").isNull(), 1).otherwise(0)).alias("null_geo"),
                 F.countDistinct(F.struct("PULocationID", "civil_hour_id")).alias("keys")).first()
    return {k: int(v) for k, v in row.asDict().items()}


def feature_metrics(df):
    names = ("lag_1h", "lag_2h", "lag_24h", "lag_168h", "rolling_mean_3h", "rolling_mean_24h", "zone_cum_mean")
    expressions = [F.count("*").alias("rows"),
                   F.sum(F.when(F.col("period_hour_index") < 168, 1).otherwise(0)).alias("warmup")]
    expressions += [F.sum(F.when(F.col(name).isNull(), 1).otherwise(0)).alias("null_" + name) for name in names]
    return {k: int(v) for k, v in df.agg(*expressions).first().asDict().items()}


def validate_grid(grid, expected_rows, expected_pickups):
    m = metrics(grid)
    if (m["rows"], m["zones"], m["hours"], m["keys"], m["pickups"], m["null_geo"]) != (
            expected_rows, 263, expected_rows // 263, expected_rows, expected_pickups, 0):
        raise RuntimeError(f"Grille invalide: {m}")
    return m


def validate_features(df, expected_grid, expected_ml):
    m = feature_metrics(df)
    if m["rows"] != expected_grid or m["warmup"] != 263 * 168 or m["null_lag_168h"] != 263 * 168:
        raise RuntimeError(f"Warm-up ou lag168 invalide: {m}")
    eligible = df.where(F.col("period_hour_index") >= 168)
    nulls = eligible.agg(*[F.sum(F.when(F.col(c).isNull(), 1).otherwise(0)).alias(c) for c in ML_COLUMNS]).first().asDict()
    count = eligible.count()
    if count != expected_ml or any(nulls.values()):
        raise RuntimeError(f"Features ML incomplètes: count={count}, nulls={nulls}")
    m["ml_rows"] = count
    m["ml_feature_nulls"] = nulls
    return m, eligible


def october_differences(old, new):
    columns = ("PULocationID", "pickup_date", "hour", "pickup_count")
    left = old.select(*columns)
    right = new.select(*columns)
    return left.exceptAll(right).count() + right.exceptAll(left).count()


def write_month(df, root, month):
    target = month_path(root, month)
    staging = root / "_staging" / f"month={int(month[-2:])}"
    if target.exists():
        raise FileExistsError(target)
    if staging.exists():
        shutil.rmtree(staging)
    staging.parent.mkdir(parents=True, exist_ok=True)
    df.drop("year", "month").coalesce(2).write.mode("errorifexists").option("compression", "snappy").parquet(str(staging))
    result = facts(staging)
    target.parent.mkdir(parents=True, exist_ok=True)
    staging.rename(target)
    return result


def save_manifest(data):
    temporary = MANIFEST.with_suffix(".json.tmp")
    temporary.write_text(json.dumps(data, ensure_ascii=False, indent=2) + "\n", encoding="utf-8")
    temporary.replace(MANIFEST)


def report(data):
    lines = ["# Étape 8C — Grille et features causales des quatre saisons 2026", "",
             "Périodes distinctes : janvier, avril, juillet et octobre. Aucune cellule pour les mois absents ; `pickup_count` est la cible. Aucune transformation statistique apprise ni aucun entraînement.", "",
             "| Mois | Grille | Pickups conservés | Zéros réels | Warm-up hors ML | Observations ML | Temps (s) |",
             "| --- | ---: | ---: | ---: | ---: | ---: | ---: |"]
    for month in MONTHS:
        r = data["months"][month]
        lines.append(f"| {month} | {r['grid_metrics']['rows']:,} | {r['grid_metrics']['pickups']:,} | {r['grid_metrics']['zero_demand']:,} | {r['feature_metrics']['warmup']:,} | {r['feature_metrics']['ml_rows']:,} | {r['elapsed_seconds']:.2f} |")
    lines += ["| **Total** | **776 376** | **15 427 659** | — | **176 736** | **599 640** | — |", "",
              "## Valeurs manquantes des historiques dans la grille complète", "",
              "| Mois | lag 1h | lag 2h | lag 24h | lag 168h | moyenne 3h | moyenne 24h | cumul antérieur |",
              "| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |"]
    for month in MONTHS:
        f = data["months"][month]["feature_metrics"]
        lines.append("| " + month + " | " + " | ".join(f"{f['null_' + name]:,}" for name in (
            "lag_1h", "lag_2h", "lag_24h", "lag_168h", "rolling_mean_3h", "rolling_mean_24h", "zone_cum_mean")) + " |")
    lines += ["", "Après retrait du warm-up, toutes les features candidates de base sont vérifiées sans NULL. `pickup_count=0` reste une observation de demande nulle ; un lag indisponible est NULL.", "",
              "## Stockage et intégrité", "",
              "| Mois | Grille (octets) | Features ML (octets) | Différences avec l'ancienne grille d'octobre |",
              "| --- | ---: | ---: | ---: |"]
    for month in MONTHS:
        r = data["months"][month]
        diff = r["historic_october_differences"]
        lines.append(f"| {month} | {r['grid_output']['bytes']:,} | {r['ml_output']['bytes']:,} | {diff if diff is not None else '—'} |")
    lines += ["",
              "Les comptes exacts et empreintes de chaque part Parquet figurent dans `data/processed/step8c_manifest_v1.json`.", "",
              "## Contrôles anti-fuite", "",
              "Chaque fenêtre est partitionnée par `(PULocationID, year, month)`. Les lags lisent uniquement des heures antérieures de la même période ; les moyennes utilisent des bornes de fenêtre terminant à `t-1`. Le warm-up de 168 heures est gardé dans la grille et retiré seulement du dataset ML. La grille contient des zéros réels ; un lag absent reste NULL. Octobre n'est pas un test inédit. Aucun revenu, montant, distance ou pickup contemporain ne fait partie des colonnes candidates.", "",
              "## Variables candidates et disponibilité", "",
              "Le dictionnaire détaillé est dans `docs/step8C_feature_dictionary.md`. Les encodages cycliques sont des fonctions déterministes du calendrier. Mois et saison sont des candidats exploratoires : un seul mois par saison ne représente pas une saison complète. La sélection et les encodeurs appris devront être ajustés uniquement sur le train en 8D.", "",
              "## Compatibilité octobre", "",
              "La nouvelle grille d'octobre a été comparée à la grille historique pour ses 195 672 clés et ses 4 359 650 pickups ; le manifeste contient le nombre de différences cellule par cellule.", "",
              "## Exécution", "", "`.\\.venv\\Scripts\\python.exe -B scripts\\step8c_build_features_multimonth.py`", ""]
    REPORT.write_text("\n".join(lines), encoding="utf-8")
    marker = "## Étape 8C — grille et features saisonnières"
    content = README.read_text(encoding="utf-8")
    if marker not in content:
        README.write_text(content + f"\n{marker}\n\nGrille validée : 776 376 cellules ; dataset ML causal : 599 640 observations sur janvier, avril, juillet et octobre 2026. Voir [rapport 8C](docs/step8C_feature_engineering_report.md). Aucun modèle entraîné.\n", encoding="utf-8")


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--month", choices=MONTHS)
    args = parser.parse_args()
    source = json.loads(SOURCE_MANIFEST.read_text(encoding="utf-8"))
    if set(source["months"]) != set(MONTHS):
        raise RuntimeError("Manifeste 8B incomplet")
    os.environ.setdefault("PYSPARK_PYTHON", sys.executable)
    os.environ.setdefault("PYSPARK_DRIVER_PYTHON", sys.executable)
    spark = (SparkSession.builder.appName("Step8C_SeasonalFeatures").master("local[2]")
             .config("spark.driver.memory", "2g").config("spark.sql.shuffle.partitions", "4")
             .config("spark.sql.session.timeZone", "UTC")
             .config("spark.sql.timestampType", "TIMESTAMP_NTZ")
             .config("spark.sql.parquet.compression.codec", "snappy").getOrCreate())
    spark.sparkContext.setLogLevel("WARN")
    try:
        geo = zones(spark)
        data = json.loads(MANIFEST.read_text(encoding="utf-8")) if MANIFEST.exists() else {
            "version": 1, "source_8b_sha256": sha256(SOURCE_MANIFEST), "geojson_sha256": sha256(GEO),
            "spark": {"master": "local[2]", "driver_memory": "2g", "shuffle_partitions": 4,
                      "session_timezone": "UTC", "timestamp_type": "TIMESTAMP_NTZ"},
            "baseline_features": list(ML_COLUMNS), "candidate_additions": ["month", "season"], "months": {}}
        if data["source_8b_sha256"] != sha256(SOURCE_MANIFEST) or data["geojson_sha256"] != sha256(GEO):
            raise RuntimeError("Source 8B ou zones modifiées depuis 8C")
        for month in ((args.month,) if args.month else MONTHS):
            if month in data["months"]:
                r = data["months"][month]
                if facts(month_path(GRID, month)) != r["grid_output"] or facts(month_path(FEATURES, month)) != r["ml_output"]:
                    raise RuntimeError(f"Sorties 8C modifiées: {month}")
                print(f"SKIP {month}: validé", flush=True)
                continue
            t0 = time.monotonic()
            clean_path = month_path(CLEAN, month)
            clean_facts = facts(clean_path)
            source_facts = source["months"][month]["output"]
            if (clean_facts["rows"] != source_facts["row_count"] or
                clean_facts["bytes"] != source_facts["size_bytes"] or
                [(p["name"], p["sha256"]) for p in clean_facts["parts"]] !=
                [(p["name"], p["sha256"]) for p in source_facts["files"]]):
                raise RuntimeError(f"Parquet 8B modifié: {month}")
            clean = spark.read.parquet(str(clean_path))
            if not isinstance(clean.schema["tpep_pickup_datetime"].dataType, TimestampNTZType):
                raise RuntimeError(f"Timestamp civil incompatible: {month}")
            eligible = source["months"][month]["clean"]["is_valid_nyc_pu"]
            grid = build_grid(spark, clean, geo, month)
            grid_m = validate_grid(grid, EXPECTED_GRID[month], eligible)
            grid_target = month_path(GRID, month)
            grid_out = facts(grid_target) if grid_target.exists() else write_month(grid, GRID, month)
            if grid_out["rows"] != EXPECTED_GRID[month]:
                raise RuntimeError(f"Grille écrite incomplète: {month}")
            grid_written = spark.read.parquet(str(month_path(GRID, month))).withColumn("year", F.lit(2026)).withColumn("month", F.lit(int(month[-2:])))
            features = build_features(grid_written)
            feat_m, ml = validate_features(features, EXPECTED_GRID[month], EXPECTED_FEATURES[month])
            # Only known-at-prediction-time candidates plus target/key; no contemporary trip metrics.
            selected = ml.select("PULocationID", "PULocationID_str", "Borough", "service_zone", "area_km2",
                                 "pickup_hour", "pickup_date", "civil_hour_id", "year", "month", "season",
                                 "hour", "day_of_week", "is_weekend", "hour_num", "dow_num", "hour_sin", "hour_cos",
                                 "dow_sin", "dow_cos", "is_weekend_num", "lag_1h", "lag_2h", "lag_24h", "lag_168h",
                                 "rolling_mean_3h", "rolling_mean_24h", "zone_cum_mean", "pickup_count", "label")
            ml_target = month_path(FEATURES, month)
            ml_out = facts(ml_target) if ml_target.exists() else write_month(selected, FEATURES, month)
            if ml_out["rows"] != EXPECTED_FEATURES[month]:
                raise RuntimeError(f"ML écrit incomplet: {month}")
            historic_differences = None
            if month == "2026-10":
                old = spark.read.parquet(str(HISTORIC_OCT))
                historic_differences = october_differences(old, grid_written)
                if historic_differences:
                    raise RuntimeError(f"Grille octobre différente: {historic_differences} cellules")
            data["months"][month] = {"source_clean_sha256": [p["sha256"] for p in source["months"][month]["output"]["files"]],
                                     "grid_metrics": grid_m, "feature_metrics": feat_m,
                                     "grid_output": grid_out, "ml_output": ml_out,
                                     "historic_october_differences": historic_differences,
                                     "elapsed_seconds": round(time.monotonic() - t0, 2),
                                     "completed_at_utc": datetime.now(timezone.utc).isoformat()}
            save_manifest(data)
            print(f"DONE {month}: grid={grid_m['rows']} ml={feat_m['ml_rows']}", flush=True)
        if len(data["months"]) == 4:
            report(data)
            print("8C_COMPLETE", flush=True)
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
