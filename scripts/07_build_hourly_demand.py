"""Étape 3B.3 — Construction de la grille de demande horaire NYC (Octobre 2026).

Ce script lit ``data/processed/yellow_taxi_clean.parquet`` et
``data/processed/taxi_zones_4326.geojson``, sélectionne uniquement les pickups
géographiques NYC valides (excluant les zones spéciales 264 et 265), construit
une grille temporelle complète ``(zone géographique × 744 heures)`` incluant
les créneaux à demande nulle, et écrit ``data/processed/hourly_demand.parquet``.
"""

from __future__ import annotations

import os
from pathlib import Path
import shutil
import sys

import geopandas as gpd
from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

CLEAN_PARQUET = Path("data/processed/yellow_taxi_clean.parquet")
ZONES_GEOJSON = Path("data/processed/taxi_zones_4326.geojson")
OUTPUT_PARQUET = Path("data/processed/hourly_demand.parquet")

PERIOD_START_HOUR = "2026-10-01 00:00:00"
PERIOD_END_HOUR = "2026-10-31 23:00:00"
EXPECTED_HOURS = 31 * 24  # 744 heures en octobre 2026


def create_spark_session() -> SparkSession:
    """Initialiser une SparkSession locale adaptée à 8 Go de RAM sous Windows."""
    os.environ.setdefault("PYSPARK_PYTHON", sys.executable)
    os.environ.setdefault("PYSPARK_DRIVER_PYTHON", sys.executable)
    spark = (
        SparkSession.builder.appName("BuildHourlyDemand2026_10")
        .master("local[*]")
        .config("spark.driver.memory", "2g")
        .config("spark.sql.shuffle.partitions", "8")
        .config("spark.sql.parquet.compression.codec", "snappy")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")
    return spark


def write_parquet_safely(df: DataFrame, target_path: Path, num_parts: int = 2) -> None:
    """Écrire un Parquet de façon atomique pour garantir la réexécutabilité."""
    target_path.parent.mkdir(parents=True, exist_ok=True)
    tmp_path = target_path.with_name(target_path.name + ".tmp")
    if tmp_path.exists():
        shutil.rmtree(tmp_path)

    df.coalesce(num_parts).write.mode("overwrite").parquet(str(tmp_path))

    if target_path.exists():
        shutil.rmtree(target_path)
    tmp_path.rename(target_path)


def main() -> int:
    """Construire et contrôler la table agrégée de demande horaire par zone."""
    if not CLEAN_PARQUET.exists():
        raise FileNotFoundError(
            f"Dataset nettoyé introuvable : {CLEAN_PARQUET}. Exécutez d'abord 05_clean_yellow_taxi.py."
        )
    if not ZONES_GEOJSON.exists():
        raise FileNotFoundError(
            f"Référentiel géographique introuvable : {ZONES_GEOJSON}. Exécutez d'abord 06_prepare_taxi_zones.py."
        )

    # Extraire uniquement les zones géographiques NYC disposant d'un polygone
    gdf_zones = gpd.read_file(ZONES_GEOJSON)
    geo_zones_df = gdf_zones.loc[
        gdf_zones["has_geometry"] & (~gdf_zones["is_special_zone"]),
        ["LocationID", "Borough", "Zone", "service_zone", "area_km2"],
    ].copy()
    geo_zones_df["LocationID"] = geo_zones_df["LocationID"].astype(int)
    geo_zones_count = len(geo_zones_df)

    spark = create_spark_session()
    try:
        df_clean = spark.read.parquet(str(CLEAN_PARQUET))

        # Vérification des pickups éligibles avant agrégation
        df_eligible = df_clean.filter(F.col("is_valid_nyc_pu"))
        eligible_pickups = df_eligible.count()

        # Agrégation des courses observées par (PULocationID, pickup_hour)
        df_obs = df_eligible.groupBy("PULocationID", "pickup_hour").agg(
            F.count("*").alias("pickup_count"),
            F.round(F.avg("trip_distance_clean"), 3).alias("avg_distance_clean"),
            F.round(F.avg("duration_min_clean"), 2).alias("avg_duration_min_clean"),
            F.round(F.avg("total_amount_clean"), 2).alias("avg_total_amount_clean"),
            F.round(
                F.sum(F.coalesce(F.col("total_amount_clean"), F.lit(0.0))), 2
            ).alias("total_revenue_clean"),
            F.round(F.avg("passenger_count"), 2).alias("avg_passenger_count"),
            F.sum(F.when(F.col("is_ehail"), 1).otherwise(0)).alias("ehail_trip_count"),
            F.sum(F.when(F.col("is_negative_amount"), 1).otherwise(0)).alias(
                "negative_amount_count"
            ),
        )

        # Identifier les zones géographiques ayant enregistré au moins 1 départ
        active_zone_ids = (
            df_obs.select("PULocationID")
            .distinct()
            .withColumn("is_active_zone", F.lit(True))
        )

        # Référentiel Spark des zones géographiques + calendrier horaire complet (744 h)
        df_zones_spark = spark.createDataFrame(geo_zones_df).withColumnRenamed(
            "LocationID", "PULocationID"
        )
        df_zones_spark = df_zones_spark.join(
            F.broadcast(active_zone_ids), on="PULocationID", how="left"
        ).fillna({"is_active_zone": False})

        df_hours = spark.sql(
            f"""
            SELECT explode(
                sequence(
                    TIMESTAMP '{PERIOD_START_HOUR}',
                    TIMESTAMP '{PERIOD_END_HOUR}',
                    INTERVAL 1 HOUR
                )
            ) AS pickup_hour
            """
        )

        # Grille complète (zones géographiques × 744 heures) avec zéros explicites
        df_grid = df_zones_spark.crossJoin(F.broadcast(df_hours))

        df_hourly = (
            df_grid.join(df_obs, on=["PULocationID", "pickup_hour"], how="left")
            .fillna(
                {
                    "pickup_count": 0,
                    "total_revenue_clean": 0.0,
                    "ehail_trip_count": 0,
                    "negative_amount_count": 0,
                }
            )
            .withColumn("pickup_date", F.to_date("pickup_hour"))
            .withColumn("year", F.year("pickup_hour"))
            .withColumn("month", F.month("pickup_hour"))
            .withColumn("day", F.dayofmonth("pickup_hour"))
            .withColumn("hour", F.hour("pickup_hour"))
            # Jour de semaine ISO : 1 = Lundi ... 7 = Dimanche
            .withColumn("day_of_week", ((F.dayofweek("pickup_hour") + 5) % 7) + 1)
            .withColumn("is_weekend", F.col("day_of_week") >= 6)
            .orderBy("PULocationID", "pickup_hour")
        )

        write_parquet_safely(df_hourly, OUTPUT_PARQUET, num_parts=2)

        # Relecture et contrôles de cohérence obligatoires
        df_check = spark.read.parquet(str(OUTPUT_PARQUET))
        check = df_check.agg(
            F.count("*").alias("total_rows"),
            F.countDistinct("PULocationID").alias("distinct_zones"),
            F.countDistinct("pickup_hour").alias("distinct_hours"),
            F.sum("pickup_count").alias("sum_pickups"),
            F.sum(F.when(F.col("pickup_count") == 0, 1).otherwise(0)).alias("zero_demand_rows"),
            F.sum(F.when(F.col("is_active_zone") & (F.col("pickup_count") == 0), 1).otherwise(0)).alias("active_zero_rows"),
            F.min("pickup_hour").alias("min_hour"),
            F.max("pickup_hour").alias("max_hour"),
            F.sum(F.when(F.col("Borough").isNull() | F.col("Zone").isNull(), 1).otherwise(0)).alias("null_meta"),
        ).first()

        assert check is not None
        total_rows = int(check["total_rows"])
        sum_pickups = int(check["sum_pickups"])
        expected_grid_rows = geo_zones_count * EXPECTED_HOURS

        if total_rows != expected_grid_rows:
            raise AssertionError(
                f"Incohérence grille : {total_rows} lignes vs {expected_grid_rows} attendues."
            )
        if sum_pickups != eligible_pickups:
            raise AssertionError(
                f"Incohérence pickups : somme agrégée={sum_pickups} vs éligibles={eligible_pickups}."
            )

        active_zones_count = (
            df_check.filter(F.col("is_active_zone"))
            .select("PULocationID")
            .distinct()
            .count()
        )

        print("=== CONTRÔLES ÉTAPE 3B.3 — HOURLY DEMAND ===")
        print(f"Sortie écrite                  : {OUTPUT_PARQUET}")
        print(f"Zones géographiques (GeoJSON)  : {geo_zones_count:,} (actives : {active_zones_count:,})")
        print(f"Heures distinctes              : {int(check['distinct_hours']):,} ({check['min_hour']} -> {check['max_hour']})")
        print(f"Lignes dans hourly_demand      : {total_rows:,} (attendu : {expected_grid_rows:,})")
        print(f"Créneaux à demande nulle (= 0) : {int(check['zero_demand_rows']):,} (dont zones actives : {int(check['active_zero_rows']):,})")
        print(f"Somme pickup_count agrégée     : {sum_pickups:,}")
        print(f"Pickups éligibles (clean)      : {eligible_pickups:,}")
        print(f"Concordance exacte             : {'OUI' if sum_pickups == eligible_pickups else 'NON'}")
        print(f"Métadonnées Borough/Zone NULL  : {int(check['null_meta']):,}")

        print("\n--- Schéma final hourly_demand.parquet ---")
        df_check.printSchema()

        print("\n--- Aperçu des 10 créneaux les plus demandés ---")
        (
            df_check.select(
                "PULocationID", "Borough", "Zone", "pickup_hour",
                "day_of_week", "is_weekend", "pickup_count",
                "avg_distance_clean", "avg_duration_min_clean", "avg_total_amount_clean"
            )
            .orderBy(F.desc("pickup_count"))
            .show(10, truncate=False)
        )

        return 0
    finally:
        spark.stop()


if __name__ == "__main__":
    try:
        sys.exit(main())
    except Exception as exc:
        print(f"Erreur dans 07_build_hourly_demand.py : {exc}", file=sys.stderr)
        sys.exit(1)
