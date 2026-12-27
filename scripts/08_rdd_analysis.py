"""Étape 4A — Analytique distribuée avec Spark RDD (PySpark).

Ce script démontre les transformations et actions fondamentales des RDD Spark
(``map``, ``filter``, ``reduceByKey``, ``count``, ``take``, ``takeOrdered``)
sur les données nettoyées d'octobre 2026, tout en respectant la contrainte de
8 Go de RAM sous Windows et sans modifier ``data/raw/`` ni ``data/processed/``.
"""

from __future__ import annotations

from operator import add
import os
from pathlib import Path
import sys
import time

from pyspark.sql import SparkSession
from pyspark.sql import functions as F

CLEAN_PARQUET = Path("data/processed/yellow_taxi_clean.parquet")
HOURLY_PARQUET = Path("data/processed/hourly_demand.parquet")


def create_spark_session() -> SparkSession:
    """Initialiser une SparkSession locale optimisée pour 8 Go de RAM sous Windows.

    Sous Windows, les workers Python exécutant les lambdas RDD doivent utiliser
    exactement le même interpréteur Python que le driver.
    """
    os.environ["PYSPARK_PYTHON"] = sys.executable
    os.environ["PYSPARK_DRIVER_PYTHON"] = sys.executable

    spark = (
        SparkSession.builder.appName("Step4_RDD_Analysis")
        .master("local[*]")
        .config("spark.driver.memory", "2g")
        .config("spark.sql.shuffle.partitions", "8")
        .config("spark.default.parallelism", "4")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")
    return spark


def main() -> int:
    """Exécuter les analyses RDD et contrôler la cohérence avec hourly_demand."""
    if not CLEAN_PARQUET.exists():
        raise FileNotFoundError(f"Fichier introuvable : {CLEAN_PARQUET}")
    if not HOURLY_PARQUET.exists():
        raise FileNotFoundError(f"Fichier introuvable : {HOURLY_PARQUET}")

    t_global_start = time.perf_counter()
    spark = create_spark_session()

    try:
        # ------------------------------------------------------------------
        # 1. Lecture Parquet avec projection minimale avant conversion en RDD
        #    (évite de sérialiser les 46 colonnes vers les workers Python)
        # ------------------------------------------------------------------
        t0 = time.perf_counter()
        df_proj = spark.read.parquet(str(CLEAN_PARQUET)).select(
            "PULocationID",
            "PU_Borough",
            "PU_Zone",
            "pickup_hour_of_day",
            "is_valid_nyc_pu",
        )
        # Conversion DataFrame -> RDD distribué de Spark Row
        trips_rdd = df_proj.rdd
        t_load = time.perf_counter() - t0

        # Action take() : inspecter 5 éléments sans collecter tout le RDD
        # Note : sous Windows + Spark 4, appeler take(5) directement sur une partition
        # de >1M lignes provoque un reset socket côté JVM quand le worker Python ferme
        # le flux après 5 lignes ; on borne donc la source à 20 lignes avant take(5).
        sample_rows = df_proj.limit(20).rdd.take(5)
        print("=== 1. APERÇU DU RDD BRUT (take(5)) ===")
        for idx, row in enumerate(sample_rows, start=1):
            print(
                f"  [{idx}] PU={row['PULocationID']} | Borough={row['PU_Borough']} | "
                f"Zone={row['PU_Zone']} | Heure={row['pickup_hour_of_day']}h | "
                f"is_valid_nyc_pu={row['is_valid_nyc_pu']}"
            )

        # ------------------------------------------------------------------
        # 2. Action count() + transformation filter()
        #    Exclure les zones spéciales 264 et 265 pour la demande NYC
        # ------------------------------------------------------------------
        t0 = time.perf_counter()
        total_clean_trips = trips_rdd.count()
        t_count_all = time.perf_counter() - t0

        t0 = time.perf_counter()
        nyc_trips_rdd = trips_rdd.filter(lambda row: bool(row["is_valid_nyc_pu"]))
        total_nyc_pickups = nyc_trips_rdd.count()
        t_filter_count = time.perf_counter() - t0

        excluded_special = total_clean_trips - total_nyc_pickups
        print("\n=== 2. COMPTAGE DISTRIBUÉ ET FILTRAGE RDD (filter + count) ===")
        print(f"  Total trajets clean (toutes zones) : {total_clean_trips:,} ({t_count_all:.2f} s)")
        print(f"  Pickups géographiques NYC valides  : {total_nyc_pickups:,} ({t_filter_count:.2f} s)")
        print(f"  Pickups spéciaux exclus (264/265)  : {excluded_special:,}")

        # ------------------------------------------------------------------
        # 3. Nombre de trajets par Borough (map + reduceByKey)
        #    map() produit des paires (Borough, 1), reduceByKey(add) agrège
        #    localement dans chaque partition avant le shuffle réseau.
        # ------------------------------------------------------------------
        t0 = time.perf_counter()
        borough_counts = (
            nyc_trips_rdd.map(lambda row: (row["PU_Borough"], 1))
            .reduceByKey(add)
            .sortBy(lambda kv: kv[1], ascending=False)
            .collect()  # Sûr : au plus 6 boroughs NYC
        )
        t_borough = time.perf_counter() - t0

        print(f"\n=== 3. PICKUPS PAR BOROUGH (RDD map + reduceByKey) [{t_borough:.2f} s] ===")
        for borough, count in borough_counts:
            pct = count / total_nyc_pickups * 100.0
            print(f"  - {borough:<15} : {count:>10,} ({pct:6.2f} %)")

        # ------------------------------------------------------------------
        # 4. Nombre de pickups par heure (0..23h) via map + reduceByKey
        # ------------------------------------------------------------------
        t0 = time.perf_counter()
        hourly_counts = (
            nyc_trips_rdd.map(lambda row: (int(row["pickup_hour_of_day"]), 1))
            .reduceByKey(add)
            .sortByKey(ascending=True)
            .collect()  # Sûr : exactement 24 heures
        )
        t_hourly = time.perf_counter() - t0

        print(f"\n=== 4. PICKUPS PAR HEURE (RDD map + reduceByKey) [{t_hourly:.2f} s] ===")
        for hour_val, count in hourly_counts:
            pct = count / total_nyc_pickups * 100.0
            print(f"  - {hour_val:02d}h : {count:>9,} ({pct:5.2f} %)")

        # ------------------------------------------------------------------
        # 5. Top 10 des zones les plus fréquentées (map + reduceByKey + sortBy + take)
        # ------------------------------------------------------------------
        t0 = time.perf_counter()
        top_zones = (
            nyc_trips_rdd.map(
                lambda row: (
                    (int(row["PULocationID"]), row["PU_Borough"], row["PU_Zone"]),
                    1,
                )
            )
            .reduceByKey(add)
            .sortBy(lambda kv: kv[1], ascending=False)
            .take(10)
        )
        t_top_zones = time.perf_counter() - t0

        print(f"\n=== 5. TOP 10 ZONES PICKUP (RDD map + reduceByKey + sortBy + take) [{t_top_zones:.2f} s] ===")
        for rank, ((loc_id, borough, zone), count) in enumerate(top_zones, start=1):
            pct = count / total_nyc_pickups * 100.0
            print(f"  {rank:>2}. ID {loc_id:>3} | {borough:<11} | {zone:<38} : {count:>8,} ({pct:4.2f} %)")

        # ------------------------------------------------------------------
        # 6. Validation croisée obligatoire avec hourly_demand.parquet
        # ------------------------------------------------------------------
        t0 = time.perf_counter()
        df_hd = spark.read.parquet(str(HOURLY_PARQUET))
        hd_total = int(df_hd.agg(F.sum("pickup_count")).first()[0])
        hd_boroughs = {
            row["Borough"]: int(row["total_pickups"])
            for row in df_hd.groupBy("Borough")
            .agg(F.sum("pickup_count").alias("total_pickups"))
            .collect()
        }
        t_validate = time.perf_counter() - t0

        rdd_borough_map = dict(borough_counts)
        borough_sum_rdd = sum(rdd_borough_map.values())
        hour_sum_rdd = sum(c for _, c in hourly_counts)

        if total_nyc_pickups != 4_359_650:
            raise AssertionError(
                f"Volume NYC inattendu : {total_nyc_pickups} vs 4,359,650."
            )
        if total_nyc_pickups != hd_total or borough_sum_rdd != hd_total or hour_sum_rdd != hd_total:
            raise AssertionError(
                f"Incohérence totaux : RDD={total_nyc_pickups}, "
                f"Borough={borough_sum_rdd}, Heure={hour_sum_rdd}, hourly_demand={hd_total}"
            )
        for borough, hd_val in hd_boroughs.items():
            rdd_val = rdd_borough_map.get(borough, 0)
            if rdd_val != hd_val:
                raise AssertionError(
                    f"Écart sur le borough {borough} : RDD={rdd_val} vs hourly_demand={hd_val}"
                )

        total_elapsed = time.perf_counter() - t_global_start
        print("\n=== 6. VALIDATION CROISÉE RDD <-> HOURLY_DEMAND ===")
        print(f"  Somme RDD pickups NYC         : {total_nyc_pickups:,}")
        print(f"  Somme hourly_demand.parquet   : {hd_total:,}")
        print(f"  Somme RDD par Borough         : {borough_sum_rdd:,}")
        print(f"  Somme RDD par Heure           : {hour_sum_rdd:,}")
        print(f"  Concordance exacte Boroughs   : OUI ({len(hd_boroughs)} boroughs vérifiés)")
        print(f"  Temps validation              : {t_validate:.2f} s")
        print(f"  Durée totale script 08        : {total_elapsed:.2f} s (init Parquet+RDD: {t_load:.2f} s)")

        return 0
    finally:
        spark.stop()


if __name__ == "__main__":
    try:
        sys.exit(main())
    except Exception as exc:
        print(f"Erreur dans 08_rdd_analysis.py : {exc}", file=sys.stderr)
        sys.exit(1)
