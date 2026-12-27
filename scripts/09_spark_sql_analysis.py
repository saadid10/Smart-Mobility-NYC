"""Étape 4B — Analytique distribuée avec Spark SQL (PySpark).

Ce script enregistre les tables Parquet nettoyées en vues SQL temporaires,
exécute de vraies requêtes Spark SQL sur la demande (Borough, heure, jour de
semaine, Top 10 zones), les flux Pickup -> Dropoff et les statistiques
descriptives sur les colonnes analytiques nettoyées (``*_clean``), puis
valide la concordance exacte avec ``hourly_demand.parquet``.
"""

from __future__ import annotations

import os
from pathlib import Path
import sys
import time

from pyspark.sql import DataFrame, SparkSession

CLEAN_PARQUET = Path("data/processed/yellow_taxi_clean.parquet")
HOURLY_PARQUET = Path("data/processed/hourly_demand.parquet")


def create_spark_session() -> SparkSession:
    """Initialiser une SparkSession locale adaptée à 8 Go de RAM sous Windows."""
    os.environ["PYSPARK_PYTHON"] = sys.executable
    os.environ["PYSPARK_DRIVER_PYTHON"] = sys.executable

    spark = (
        SparkSession.builder.appName("Step4_SparkSQL_Analysis")
        .master("local[*]")
        .config("spark.driver.memory", "2g")
        .config("spark.sql.shuffle.partitions", "8")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")
    return spark


def run_timed_sql(spark: SparkSession, title: str, query: str) -> tuple[DataFrame, float]:
    """Exécuter une requête Spark SQL et mesurer son temps d'exécution."""
    t0 = time.perf_counter()
    df_res = spark.sql(query)
    # Matérialisation légère pour mesurer le temps réel d'exécution
    rows = df_res.collect()
    elapsed = time.perf_counter() - t0
    print(f"\n=== {title} [{elapsed:.2f} s] ===")
    df_out = spark.createDataFrame(rows, schema=df_res.schema) if rows else df_res
    df_out.show(30, truncate=False)
    return df_out, elapsed


def main() -> int:
    """Exécuter les requêtes Spark SQL et les validations obligatoires."""
    if not CLEAN_PARQUET.exists():
        raise FileNotFoundError(f"Fichier introuvable : {CLEAN_PARQUET}")
    if not HOURLY_PARQUET.exists():
        raise FileNotFoundError(f"Fichier introuvable : {HOURLY_PARQUET}")

    t_global_start = time.perf_counter()
    spark = create_spark_session()

    try:
        # Enregistrement des vues temporaires sans cache massif en RAM
        spark.read.parquet(str(CLEAN_PARQUET)).createOrReplaceTempView("trips_clean")
        spark.read.parquet(str(HOURLY_PARQUET)).createOrReplaceTempView("hourly_demand")

        # ------------------------------------------------------------------
        # Q0 — Contrôle de cohérence global entre trips_clean et hourly_demand
        # ------------------------------------------------------------------
        q0_sql = """
        SELECT
            (SELECT COUNT(*) FROM trips_clean) AS total_clean_trajets,
            (SELECT COUNT(*) FROM trips_clean WHERE is_valid_nyc_pu = TRUE) AS pickups_nyc_valides,
            (SELECT COUNT(*) FROM trips_clean WHERE is_valid_nyc_pu = FALSE) AS pickups_speciaux_264_265,
            (SELECT SUM(pickup_count) FROM hourly_demand) AS somme_hourly_demand
        """
        df_q0, t0 = run_timed_sql(
            spark, "Q0. CONTRÔLE GLOBAL (TRIPS_CLEAN vs HOURLY_DEMAND)", q0_sql
        )
        q0_row = df_q0.first()
        assert q0_row is not None
        if int(q0_row["pickups_nyc_valides"]) != 4_359_650 or int(q0_row["somme_hourly_demand"]) != 4_359_650:
            raise AssertionError(f"Incohérence globale détectée : {q0_row.asDict()}")

        # ------------------------------------------------------------------
        # Q1 — Demande par Borough (uniquement is_valid_nyc_pu = TRUE)
        # ------------------------------------------------------------------
        q1_sql = """
        SELECT
            PU_Borough AS Borough,
            COUNT(*) AS nb_pickups,
            ROUND(COUNT(*) * 100.0 / SUM(COUNT(*)) OVER (), 2) AS part_pct,
            COUNT(DISTINCT PULocationID) AS zones_actives,
            COUNT(trip_distance_clean) AS nb_valides_distance,
            ROUND(AVG(trip_distance_clean), 2) AS dist_moy_mi,
            COUNT(duration_min_clean) AS nb_valides_duree,
            ROUND(AVG(duration_min_clean), 2) AS duree_moy_min,
            COUNT(total_amount_clean) AS nb_valides_montant,
            SUM(CASE WHEN is_negative_amount THEN 1 ELSE 0 END) AS nb_montants_negatifs,
            ROUND(AVG(total_amount_clean), 2) AS montant_moy_clean_usd,
            ROUND(SUM(COALESCE(total_amount_clean, 0.0)), 2) AS revenu_positif_clean_usd
        FROM trips_clean
        WHERE is_valid_nyc_pu = TRUE
        GROUP BY PU_Borough
        ORDER BY nb_pickups DESC
        """
        df_q1, t1 = run_timed_sql(
            spark, "Q1. DEMANDE ET INDICATEURS PAR BOROUGH (is_valid_nyc_pu = TRUE)", q1_sql
        )

        # Vérification croisée des totaux par Borough avec hourly_demand
        hd_borough_rows = spark.sql(
            """
            SELECT Borough, SUM(pickup_count) AS hd_pickups
            FROM hourly_demand
            GROUP BY Borough
            """
        ).collect()
        hd_borough_map = {r["Borough"]: int(r["hd_pickups"]) for r in hd_borough_rows}
        sql_borough_map = {r["Borough"]: int(r["nb_pickups"]) for r in df_q1.collect()}
        if sql_borough_map != hd_borough_map:
            raise AssertionError(
                f"Écart Borough Spark SQL vs hourly_demand : {sql_borough_map} vs {hd_borough_map}"
            )

        # ------------------------------------------------------------------
        # Q2 — Demande par heure de la journée (0..23h)
        # ------------------------------------------------------------------
        q2_sql = """
        SELECT
            pickup_hour_of_day AS heure,
            COUNT(*) AS nb_pickups,
            ROUND(COUNT(*) * 100.0 / SUM(COUNT(*)) OVER (), 2) AS part_pct,
            COUNT(trip_distance_clean) AS nb_valides_dist,
            ROUND(AVG(trip_distance_clean), 2) AS dist_moy_mi,
            COUNT(duration_min_clean) AS nb_valides_duree,
            ROUND(AVG(duration_min_clean), 2) AS duree_moy_min,
            COUNT(total_amount_clean) AS nb_valides_montant,
            ROUND(AVG(total_amount_clean), 2) AS montant_moy_clean_usd
        FROM trips_clean
        WHERE is_valid_nyc_pu = TRUE
        GROUP BY pickup_hour_of_day
        ORDER BY heure ASC
        """
        df_q2, t2 = run_timed_sql(
            spark, "Q2. DEMANDE PAR HEURE DE LA JOURNÉE (0..23h)", q2_sql
        )

        # ------------------------------------------------------------------
        # Q3 — Demande par jour de la semaine (ISO 1=Lundi..7=Dimanche)
        # ------------------------------------------------------------------
        q3_sql = """
        SELECT
            pickup_day_of_week AS jour_iso,
            CASE pickup_day_of_week
                WHEN 1 THEN 'Lundi'
                WHEN 2 THEN 'Mardi'
                WHEN 3 THEN 'Mercredi'
                WHEN 4 THEN 'Jeudi'
                WHEN 5 THEN 'Vendredi'
                WHEN 6 THEN 'Samedi'
                WHEN 7 THEN 'Dimanche'
            END AS nom_jour,
            is_weekend,
            COUNT(DISTINCT pickup_date) AS nb_occurrences_oct,
            COUNT(*) AS nb_pickups,
            ROUND(COUNT(*) * 1.0 / COUNT(DISTINCT pickup_date), 0) AS moy_pickups_par_jour,
            ROUND(COUNT(*) * 100.0 / SUM(COUNT(*)) OVER (), 2) AS part_pct,
            ROUND(AVG(trip_distance_clean), 2) AS dist_moy_mi,
            ROUND(AVG(duration_min_clean), 2) AS duree_moy_min,
            ROUND(AVG(total_amount_clean), 2) AS montant_moy_clean_usd
        FROM trips_clean
        WHERE is_valid_nyc_pu = TRUE
        GROUP BY pickup_day_of_week, is_weekend
        ORDER BY pickup_day_of_week ASC
        """
        df_q3, t3 = run_timed_sql(
            spark, "Q3. DEMANDE PAR JOUR DE LA SEMAINE (is_valid_nyc_pu = TRUE)", q3_sql
        )

        q3b_sql = """
        SELECT
            CASE WHEN is_weekend THEN 'Week-end (Sam-Dim)' ELSE 'Semaine (Lun-Ven)' END AS periode,
            COUNT(DISTINCT pickup_date) AS nb_jours,
            SUM(pickup_count) AS nb_pickups,
            ROUND(SUM(pickup_count) * 1.0 / COUNT(DISTINCT pickup_date), 0) AS moy_pickups_jour,
            ROUND(SUM(pickup_count) * 100.0 / SUM(SUM(pickup_count)) OVER (), 2) AS part_pct
        FROM hourly_demand
        GROUP BY is_weekend
        ORDER BY is_weekend ASC
        """
        _, t3b = run_timed_sql(
            spark, "Q3b. COMPARAISON SEMAINE VS WEEK-END (HOURLY_DEMAND)", q3b_sql
        )

        # ------------------------------------------------------------------
        # Q4 — Top 10 des zones de pickup (is_valid_nyc_pu = TRUE)
        # ------------------------------------------------------------------
        q4_sql = """
        SELECT
            PULocationID,
            PU_Borough AS Borough,
            PU_Zone AS Zone,
            COUNT(*) AS nb_pickups,
            ROUND(COUNT(*) * 100.0 / 4359650.0, 2) AS part_nyc_pct,
            COUNT(total_amount_clean) AS nb_valides_montant,
            ROUND(AVG(trip_distance_clean), 2) AS dist_moy_mi,
            ROUND(AVG(duration_min_clean), 2) AS duree_moy_min,
            ROUND(AVG(total_amount_clean), 2) AS montant_moy_clean_usd,
            ROUND(SUM(COALESCE(total_amount_clean, 0.0)), 2) AS revenu_positif_clean_usd
        FROM trips_clean
        WHERE is_valid_nyc_pu = TRUE
        GROUP BY PULocationID, PU_Borough, PU_Zone
        ORDER BY nb_pickups DESC
        LIMIT 10
        """
        _, t4 = run_timed_sql(
            spark, "Q4. TOP 10 ZONES DE PICKUP (is_valid_nyc_pu = TRUE)", q4_sql
        )

        # ------------------------------------------------------------------
        # Q5 — Analyse des flux Pickup -> Dropoff
        #      (5a : flux intra-NYC géographiques ; 5b : matrice Borough->Borough ;
        #       5c : flux sortants vers zone 265 Outside of NYC)
        # ------------------------------------------------------------------
        q5a_sql = """
        SELECT
            PULocationID,
            PU_Borough,
            PU_Zone,
            DOLocationID,
            DO_Borough,
            DO_Zone,
            COUNT(*) AS nb_trajets,
            ROUND(AVG(trip_distance_clean), 2) AS dist_moy_mi,
            ROUND(AVG(duration_min_clean), 2) AS duree_moy_min,
            ROUND(AVG(total_amount_clean), 2) AS montant_moy_clean_usd
        FROM trips_clean
        WHERE is_valid_nyc_pu = TRUE
          AND is_special_do_zone = FALSE
        GROUP BY PULocationID, PU_Borough, PU_Zone, DOLocationID, DO_Borough, DO_Zone
        ORDER BY nb_trajets DESC
        LIMIT 15
        """
        _, t5a = run_timed_sql(
            spark, "Q5a. TOP 15 CORRIDORS PICKUP -> DROPOFF (GÉOGRAPHIQUES NYC)", q5a_sql
        )

        q5b_sql = """
        SELECT
            PU_Borough,
            DO_Borough,
            COUNT(*) AS nb_trajets,
            ROUND(COUNT(*) * 100.0 / SUM(COUNT(*)) OVER (), 2) AS part_pct,
            ROUND(AVG(trip_distance_clean), 2) AS dist_moy_mi,
            ROUND(AVG(total_amount_clean), 2) AS montant_moy_clean_usd
        FROM trips_clean
        WHERE is_valid_nyc_pu = TRUE
          AND is_special_do_zone = FALSE
        GROUP BY PU_Borough, DO_Borough
        ORDER BY nb_trajets DESC
        LIMIT 15
        """
        _, t5b = run_timed_sql(
            spark, "Q5b. MATRICE DES FLUX INTER-BOROUGHS (TOP 15)", q5b_sql
        )

        q5c_sql = """
        SELECT
            PULocationID,
            PU_Borough,
            PU_Zone,
            DOLocationID,
            DO_Zone,
            COUNT(*) AS nb_trajets,
            ROUND(AVG(trip_distance_clean), 2) AS dist_moy_mi,
            ROUND(AVG(total_amount_clean), 2) AS montant_moy_clean_usd
        FROM trips_clean
        WHERE is_valid_nyc_pu = TRUE
          AND DOLocationID = 265
        GROUP BY PULocationID, PU_Borough, PU_Zone, DOLocationID, DO_Zone
        ORDER BY nb_trajets DESC
        LIMIT 10
        """
        _, t5c = run_timed_sql(
            spark, "Q5c. TOP 10 FLUX SORTANTS DEPUIS NYC VERS ZONE 265 (OUTSIDE OF NYC)", q5c_sql
        )

        # ------------------------------------------------------------------
        # Q6 — Indicateurs descriptifs sur distances, durées et tarifs nettoyés
        # ------------------------------------------------------------------
        q6_sql = """
        SELECT
            'trip_distance_clean (mi)' AS metrique,
            COUNT(*) AS total_trajets_nyc,
            COUNT(trip_distance_clean) AS nb_valides,
            SUM(CASE WHEN trip_distance_clean IS NULL THEN 1 ELSE 0 END) AS nb_neutralises,
            ROUND(MIN(trip_distance_clean), 2) AS min_val,
            ROUND(PERCENTILE_APPROX(trip_distance_clean, 0.25), 2) AS p25,
            ROUND(PERCENTILE_APPROX(trip_distance_clean, 0.50), 2) AS mediane,
            ROUND(PERCENTILE_APPROX(trip_distance_clean, 0.75), 2) AS p75,
            ROUND(PERCENTILE_APPROX(trip_distance_clean, 0.95), 2) AS p95,
            ROUND(MAX(trip_distance_clean), 2) AS max_val,
            ROUND(AVG(trip_distance_clean), 2) AS moyenne,
            ROUND(STDDEV(trip_distance_clean), 2) AS ecart_type
        FROM trips_clean
        WHERE is_valid_nyc_pu = TRUE

        UNION ALL

        SELECT
            'duration_min_clean (min)' AS metrique,
            COUNT(*) AS total_trajets_nyc,
            COUNT(duration_min_clean) AS nb_valides,
            SUM(CASE WHEN duration_min_clean IS NULL THEN 1 ELSE 0 END) AS nb_neutralises,
            ROUND(MIN(duration_min_clean), 2) AS min_val,
            ROUND(PERCENTILE_APPROX(duration_min_clean, 0.25), 2) AS p25,
            ROUND(PERCENTILE_APPROX(duration_min_clean, 0.50), 2) AS mediane,
            ROUND(PERCENTILE_APPROX(duration_min_clean, 0.75), 2) AS p75,
            ROUND(PERCENTILE_APPROX(duration_min_clean, 0.95), 2) AS p95,
            ROUND(MAX(duration_min_clean), 2) AS max_val,
            ROUND(AVG(duration_min_clean), 2) AS moyenne,
            ROUND(STDDEV(duration_min_clean), 2) AS ecart_type
        FROM trips_clean
        WHERE is_valid_nyc_pu = TRUE

        UNION ALL

        SELECT
            'total_amount_clean (USD)' AS metrique,
            COUNT(*) AS total_trajets_nyc,
            COUNT(total_amount_clean) AS nb_valides,
            SUM(CASE WHEN total_amount_clean IS NULL THEN 1 ELSE 0 END) AS nb_neutralises,
            ROUND(MIN(total_amount_clean), 2) AS min_val,
            ROUND(PERCENTILE_APPROX(total_amount_clean, 0.25), 2) AS p25,
            ROUND(PERCENTILE_APPROX(total_amount_clean, 0.50), 2) AS mediane,
            ROUND(PERCENTILE_APPROX(total_amount_clean, 0.75), 2) AS p75,
            ROUND(PERCENTILE_APPROX(total_amount_clean, 0.95), 2) AS p95,
            ROUND(MAX(total_amount_clean), 2) AS max_val,
            ROUND(AVG(total_amount_clean), 2) AS moyenne,
            ROUND(STDDEV(total_amount_clean), 2) AS ecart_type
        FROM trips_clean
        WHERE is_valid_nyc_pu = TRUE

        UNION ALL

        SELECT
            'fare_amount_clean (USD)' AS metrique,
            COUNT(*) AS total_trajets_nyc,
            COUNT(fare_amount_clean) AS nb_valides,
            SUM(CASE WHEN fare_amount_clean IS NULL THEN 1 ELSE 0 END) AS nb_neutralises,
            ROUND(MIN(fare_amount_clean), 2) AS min_val,
            ROUND(PERCENTILE_APPROX(fare_amount_clean, 0.25), 2) AS p25,
            ROUND(PERCENTILE_APPROX(fare_amount_clean, 0.50), 2) AS mediane,
            ROUND(PERCENTILE_APPROX(fare_amount_clean, 0.75), 2) AS p75,
            ROUND(PERCENTILE_APPROX(fare_amount_clean, 0.95), 2) AS p95,
            ROUND(MAX(fare_amount_clean), 2) AS max_val,
            ROUND(AVG(fare_amount_clean), 2) AS moyenne,
            ROUND(STDDEV(fare_amount_clean), 2) AS ecart_type
        FROM trips_clean
        WHERE is_valid_nyc_pu = TRUE
        """
        _, t6 = run_timed_sql(
            spark, "Q6. INDICATEURS DESCRIPTIFS SUR MÉTRIQUES NETTOYÉES", q6_sql
        )

        # Q6b — Distinction comptable : montants positifs/nuls vs montants négatifs
        q6b_sql = """
        SELECT
            is_ehail,
            is_negative_amount,
            COUNT(*) AS nb_trajets,
            ROUND(COUNT(*) * 100.0 / SUM(COUNT(*)) OVER (), 2) AS part_pct,
            COUNT(total_amount_clean) AS nb_valides_total_clean,
            ROUND(AVG(trip_distance_clean), 2) AS dist_moy_mi,
            ROUND(AVG(total_amount_clean), 2) AS montant_moy_clean_usd,
            ROUND(SUM(total_amount), 2) AS somme_brute_usd
        FROM trips_clean
        WHERE is_valid_nyc_pu = TRUE
        GROUP BY is_ehail, is_negative_amount
        ORDER BY is_ehail ASC, is_negative_amount ASC
        """
        _, t6b = run_timed_sql(
            spark, "Q6b. VENTILATION E-HAIL ET MONTANTS NÉGATIFS (NON ASSIMILÉS À DES REVENUS)", q6b_sql
        )

        # Vérification finale de cohérence horaire SQL vs hourly_demand
        sql_hour_sum = sum(int(r["nb_pickups"]) for r in df_q2.collect())
        sql_day_sum = sum(int(r["nb_pickups"]) for r in df_q3.collect())
        if sql_hour_sum != 4_359_650 or sql_day_sum != 4_359_650:
            raise AssertionError(
                f"Incohérence sommes SQL : heure={sql_hour_sum}, jour={sql_day_sum}"
            )

        total_elapsed = time.perf_counter() - t_global_start
        print("\n=== BILAN VALIDATIONS SPARK SQL ===")
        print(f"  Somme pickups NYC (Q0/Q1/Q2/Q3) : {sql_hour_sum:,} == 4,359,650 (hourly_demand)")
        print(f"  Concordance exacte par Borough  : OUI ({len(hd_borough_map)} boroughs)")
        print(
            f"  Temps par requête (s)           : Q0={t0:.2f}, Q1={t1:.2f}, Q2={t2:.2f}, "
            f"Q3={t3:.2f}, Q3b={t3b:.2f}, Q4={t4:.2f}, Q5a={t5a:.2f}, Q5b={t5b:.2f}, "
            f"Q5c={t5c:.2f}, Q6={t6:.2f}, Q6b={t6b:.2f}"
        )
        print(f"  Durée totale script 09          : {total_elapsed:.2f} s")

        return 0
    finally:
        spark.stop()


if __name__ == "__main__":
    try:
        sys.exit(main())
    except Exception as exc:
        print(f"Erreur dans 09_spark_sql_analysis.py : {exc}", file=sys.stderr)
        sys.exit(1)
