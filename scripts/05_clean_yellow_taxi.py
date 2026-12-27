"""Étape 3B.1 — Nettoyage et enrichissement des trajets Yellow Taxi (Octobre 2026).

Ce script lit le fichier Parquet brut dans ``data/raw/yellow_taxi/`` en mode
local (8 Go RAM), applique les règles métier validées à l'étape 3A sans jamais
modifier les données brutes, neutralise les métriques suspectes dans des
colonnes analytiques séparées, puis écrit ``data/processed/yellow_taxi_clean.parquet``.
"""

from __future__ import annotations

import os
from pathlib import Path
import shutil
import sys

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

RAW_YELLOW_DIR = Path("data/raw/yellow_taxi")
RAW_LOOKUP_DIR = Path("data/raw/taxi_zone_lookup")
PROCESSED_DIR = Path("data/processed")
OUTPUT_PARQUET = PROCESSED_DIR / "yellow_taxi_clean.parquet"

# Périmètre temporel officiel de l'étude (octobre 2026)
PERIOD_START = "2026-10-01 00:00:00"
PERIOD_END = "2026-11-01 00:00:00"

# Seuils d'outliers définis après le diagnostic 3A
MAX_VALID_DISTANCE_MILES = 100.0
MAX_VALID_DURATION_SECONDS = 10800  # 3 heures
MAX_VALID_TOTAL_AMOUNT = 500.0
SPECIAL_ZONE_IDS = (264, 265)


def create_spark_session() -> SparkSession:
    """Initialiser une SparkSession locale adaptée à 8 Go de RAM sous Windows."""
    os.environ.setdefault("PYSPARK_PYTHON", sys.executable)
    os.environ.setdefault("PYSPARK_DRIVER_PYTHON", sys.executable)
    spark = (
        SparkSession.builder.appName("CleanYellowTaxi2026_10")
        .master("local[*]")
        .config("spark.driver.memory", "2g")
        .config("spark.sql.shuffle.partitions", "8")
        .config("spark.sql.parquet.compression.codec", "snappy")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")
    return spark


def find_input_files() -> tuple[list[str], str]:
    """Localiser les fichiers Parquet bruts et la table Lookup CSV."""
    parquet_files = sorted(
        str(p) for p in RAW_YELLOW_DIR.glob("*.parquet") if p.is_file()
    )
    if not parquet_files:
        raise FileNotFoundError(f"Aucun Parquet trouvé dans {RAW_YELLOW_DIR}")

    csv_files = sorted(str(p) for p in RAW_LOOKUP_DIR.glob("*.csv") if p.is_file())
    if not csv_files:
        raise FileNotFoundError(f"Aucun CSV Lookup trouvé dans {RAW_LOOKUP_DIR}")

    return parquet_files, csv_files[0]


def write_parquet_safely(df: DataFrame, target_path: Path, num_parts: int = 4) -> None:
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
    """Exécuter le pipeline de nettoyage Yellow Taxi et afficher les contrôles."""
    parquet_files, lookup_csv = find_input_files()
    spark = create_spark_session()

    try:
        df_raw = spark.read.parquet(*parquet_files)
        df_lookup = spark.read.csv(lookup_csv, header=True, inferSchema=True)

        # ------------------------------------------------------------------
        # 1. Statistiques avant nettoyage et diagnostic des exclusions
        # ------------------------------------------------------------------
        raw_counts = df_raw.agg(
            F.count("*").alias("total_raw"),
            F.sum(
                F.when(F.col("tpep_pickup_datetime").isNull(), 1).otherwise(0)
            ).alias("null_pickup_dt"),
            F.sum(
                F.when(
                    F.col("tpep_pickup_datetime") < F.lit(PERIOD_START), 1
                ).otherwise(0)
            ).alias("before_oct_2026"),
            F.sum(
                F.when(
                    F.col("tpep_pickup_datetime") >= F.lit(PERIOD_END), 1
                ).otherwise(0)
            ).alias("after_oct_2026"),
            F.sum(
                F.when(
                    F.col("PULocationID").isNull()
                    | F.col("DOLocationID").isNull()
                    | (~F.col("PULocationID").between(1, 265))
                    | (~F.col("DOLocationID").between(1, 265)),
                    1,
                ).otherwise(0)
            ).alias("invalid_zone_ids"),
            F.sum(
                F.when(
                    F.col("tpep_dropoff_datetime") < F.col("tpep_pickup_datetime"), 1
                ).otherwise(0)
            ).alias("negative_duration"),
        ).first()

        assert raw_counts is not None
        total_raw = int(raw_counts["total_raw"])

        # ------------------------------------------------------------------
        # 2. Filtrage du périmètre valide (prise en charge en octobre 2026)
        # ------------------------------------------------------------------
        df_valid = df_raw.filter(
            F.col("tpep_pickup_datetime").isNotNull()
            & (F.col("tpep_pickup_datetime") >= F.lit(PERIOD_START))
            & (F.col("tpep_pickup_datetime") < F.lit(PERIOD_END))
            & F.col("PULocationID").isNotNull()
            & F.col("DOLocationID").isNotNull()
            & F.col("PULocationID").between(1, 265)
            & F.col("DOLocationID").between(1, 265)
            & (
                F.col("tpep_dropoff_datetime").isNull()
                | (F.col("tpep_dropoff_datetime") >= F.col("tpep_pickup_datetime"))
            )
        )

        # ------------------------------------------------------------------
        # 3. Calcul des colonnes temporelles, flags et colonnes neutralisées
        # ------------------------------------------------------------------
        duration_sec_expr = (
            F.unix_timestamp("tpep_dropoff_datetime")
            - F.unix_timestamp("tpep_pickup_datetime")
        )

        df_enriched = (
            df_valid.withColumn("pickup_date", F.to_date("tpep_pickup_datetime"))
            .withColumn("pickup_hour", F.date_trunc("hour", "tpep_pickup_datetime"))
            .withColumn("pickup_hour_of_day", F.hour("tpep_pickup_datetime"))
            # Jour de semaine ISO : 1 = Lundi ... 7 = Dimanche
            .withColumn(
                "pickup_day_of_week",
                ((F.dayofweek("tpep_pickup_datetime") + 5) % 7) + 1,
            )
            .withColumn("is_weekend", F.col("pickup_day_of_week") >= 6)
            .withColumn("duration_sec_raw", duration_sec_expr)
            # Flags sur les montants (valeurs originales conservées intactes)
            .withColumn("is_negative_amount", F.col("total_amount") < 0)
            .withColumn("is_extreme_amount", F.col("total_amount") > MAX_VALID_TOTAL_AMOUNT)
            .withColumn(
                "total_amount_clean",
                F.when(
                    F.col("total_amount").isNull()
                    | F.col("is_negative_amount")
                    | F.col("is_extreme_amount"),
                    F.lit(None).cast("double"),
                ).otherwise(F.col("total_amount")),
            )
            .withColumn(
                "fare_amount_clean",
                F.when(
                    F.col("fare_amount").isNull()
                    | (F.col("fare_amount") < 0)
                    | F.col("is_negative_amount")
                    | F.col("is_extreme_amount"),
                    F.lit(None).cast("double"),
                ).otherwise(F.col("fare_amount")),
            )
            # Flags sur la distance (valeur originale trip_distance conservée)
            .withColumn(
                "is_invalid_distance",
                F.col("trip_distance").isNull() | (F.col("trip_distance") <= 0),
            )
            .withColumn(
                "is_extreme_distance",
                F.col("trip_distance") > MAX_VALID_DISTANCE_MILES,
            )
            .withColumn(
                "trip_distance_clean",
                F.when(
                    F.col("is_invalid_distance") | F.col("is_extreme_distance"),
                    F.lit(None).cast("double"),
                ).otherwise(F.col("trip_distance")),
            )
            # Flags sur la durée (neutralisation si <= 0, NULL ou > 3h)
            .withColumn(
                "is_invalid_duration",
                F.col("tpep_dropoff_datetime").isNull()
                | (F.col("duration_sec_raw") <= 0),
            )
            .withColumn(
                "is_extreme_duration",
                F.col("duration_sec_raw") > MAX_VALID_DURATION_SECONDS,
            )
            .withColumn(
                "duration_min_clean",
                F.when(
                    F.col("is_invalid_duration") | F.col("is_extreme_duration"),
                    F.lit(None).cast("double"),
                ).otherwise(F.round(F.col("duration_sec_raw") / 60.0, 2)),
            )
            # Séparation nette entre dataset général et pickups géographiques NYC
            .withColumn(
                "is_special_pu_zone", F.col("PULocationID").isin(*SPECIAL_ZONE_IDS)
            )
            .withColumn(
                "is_special_do_zone", F.col("DOLocationID").isin(*SPECIAL_ZONE_IDS)
            )
            .withColumn("is_valid_nyc_pu", ~F.col("is_special_pu_zone"))
            .withColumn("is_ehail", F.col("request_source").isNotNull())
        )

        # Jointure broadcast légère avec le Lookup pour enrichir PU et DO
        pu_lookup = df_lookup.select(
            F.col("LocationID").alias("PU_JoinID"),
            F.col("Borough").alias("PU_Borough"),
            F.col("Zone").alias("PU_Zone"),
            F.col("service_zone").alias("PU_ServiceZone"),
        )
        do_lookup = df_lookup.select(
            F.col("LocationID").alias("DO_JoinID"),
            F.col("Borough").alias("DO_Borough"),
            F.col("Zone").alias("DO_Zone"),
        )

        df_clean = (
            df_enriched.join(
                F.broadcast(pu_lookup),
                df_enriched["PULocationID"] == pu_lookup["PU_JoinID"],
                "left",
            )
            .drop("PU_JoinID")
            .join(
                F.broadcast(do_lookup),
                df_enriched["DOLocationID"] == do_lookup["DO_JoinID"],
                "left",
            )
            .drop("DO_JoinID")
        )

        # ------------------------------------------------------------------
        # 4. Écriture atomique dans data/processed/yellow_taxi_clean.parquet
        # ------------------------------------------------------------------
        write_parquet_safely(df_clean, OUTPUT_PARQUET, num_parts=4)

        # ------------------------------------------------------------------
        # 5. Relecture du fichier écrit et contrôles obligatoires
        # ------------------------------------------------------------------
        df_written = spark.read.parquet(str(OUTPUT_PARQUET))
        stats = df_written.agg(
            F.count("*").alias("total_kept"),
            F.min("tpep_pickup_datetime").alias("min_pu"),
            F.max("tpep_pickup_datetime").alias("max_pu"),
            F.min("tpep_dropoff_datetime").alias("min_do"),
            F.max("tpep_dropoff_datetime").alias("max_do"),
            F.sum(F.when(F.col("is_valid_nyc_pu"), 1).otherwise(0)).alias("valid_nyc_pu"),
            F.sum(F.when(F.col("is_special_pu_zone"), 1).otherwise(0)).alias("special_pu"),
            F.sum(
                F.when(
                    F.col("is_valid_nyc_pu") & (F.col("DOLocationID") == 265), 1
                ).otherwise(0)
            ).alias("valid_pu_do265"),
            F.sum(F.when(F.col("is_negative_amount"), 1).otherwise(0)).alias("neg_amount_kept"),
            F.sum(F.when(F.col("is_extreme_amount"), 1).otherwise(0)).alias("ext_amount_neutralized"),
            F.sum(F.when(F.col("total_amount_clean").isNull(), 1).otherwise(0)).alias("total_amount_clean_nulls"),
            F.sum(F.when(F.col("is_invalid_distance"), 1).otherwise(0)).alias("inv_distance_kept"),
            F.sum(F.when(F.col("is_extreme_distance"), 1).otherwise(0)).alias("ext_distance_neutralized"),
            F.sum(F.when(F.col("trip_distance_clean").isNull(), 1).otherwise(0)).alias("trip_distance_clean_nulls"),
            F.sum(F.when(F.col("is_invalid_duration"), 1).otherwise(0)).alias("inv_duration_neutralized"),
            F.sum(F.when(F.col("is_extreme_duration"), 1).otherwise(0)).alias("ext_duration_neutralized"),
            F.sum(F.when(F.col("duration_min_clean").isNull(), 1).otherwise(0)).alias("duration_clean_nulls"),
            F.sum(F.when(F.col("PU_Borough").isNull(), 1).otherwise(0)).alias("null_pu_borough"),
        ).first()

        assert stats is not None
        total_kept = int(stats["total_kept"])
        excluded = total_raw - total_kept

        print("=== CONTRÔLES ÉTAPE 3B.1 — YELLOW TAXI CLEAN ===")
        print(f"Sortie écrite                  : {OUTPUT_PARQUET}")
        print(f"Lignes initiales (raw)         : {total_raw:,}")
        print(f"Lignes conservées (clean)      : {total_kept:,}")
        print(f"Lignes exclues                 : {excluded:,}")
        print(f"  - pickup < 2026-10-01        : {int(raw_counts['before_oct_2026']):,}")
        print(f"  - pickup >= 2026-11-01       : {int(raw_counts['after_oct_2026']):,}")
        print(f"  - pickup NULL                : {int(raw_counts['null_pickup_dt']):,}")
        print(f"  - zone IDs invalides         : {int(raw_counts['invalid_zone_ids']):,}")
        print(f"  - durée négative             : {int(raw_counts['negative_duration']):,}")
        print(f"Plage pickup                   : {stats['min_pu']} -> {stats['max_pu']}")
        print(f"Plage dropoff                  : {stats['min_do']} -> {stats['max_do']}")
        print(f"Pickups géographiques NYC      : {int(stats['valid_nyc_pu']):,}")
        print(f"Pickups zones spéciales 264/265: {int(stats['special_pu']):,}")
        print(f"Pickup NYC valide + DO = 265   : {int(stats['valid_pu_do265']):,}")
        print(f"Montants négatifs conservés    : {int(stats['neg_amount_kept']):,}")
        print(f"Montants extrêmes (>500$)      : {int(stats['ext_amount_neutralized']):,}")
        print(f"total_amount_clean NULL total  : {int(stats['total_amount_clean_nulls']):,}")
        print(f"Distances nulles/<=0 conservées: {int(stats['inv_distance_kept']):,}")
        print(f"Distances extrêmes (>100 mi)   : {int(stats['ext_distance_neutralized']):,}")
        print(f"trip_distance_clean NULL total : {int(stats['trip_distance_clean_nulls']):,}")
        print(f"Durées <=0 neutralisées        : {int(stats['inv_duration_neutralized']):,}")
        print(f"Durées >3h neutralisées        : {int(stats['ext_duration_neutralized']):,}")
        print(f"duration_min_clean NULL total  : {int(stats['duration_clean_nulls']):,}")
        print(f"PU_Borough NULL après jointure : {int(stats['null_pu_borough']):,}")

        print("\n--- Schéma final yellow_taxi_clean.parquet ---")
        df_written.printSchema()

        return 0
    finally:
        spark.stop()


if __name__ == "__main__":
    try:
        sys.exit(main())
    except Exception as exc:
        print(f"Erreur dans 05_clean_yellow_taxi.py : {exc}", file=sys.stderr)
        sys.exit(1)
