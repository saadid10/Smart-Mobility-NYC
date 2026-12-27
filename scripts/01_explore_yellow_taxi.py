"""Étape 2.1 — Exploration technique du dataset Yellow Taxi Trip Records avec PySpark.

Ce script lit le fichier Parquet brut dans ``data/raw/yellow_taxi/`` en mode
local (adapté à une machine Windows avec 8 Go de RAM), sans convertir le
DataFrame complet en Pandas ni collecter toutes les lignes en mémoire.
"""

from __future__ import annotations

from pathlib import Path
import sys

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

YELLOW_TAXI_DIR = Path("data/raw/yellow_taxi")


def create_spark_session() -> SparkSession:
    """Initialiser une SparkSession locale adaptée à 8 Go de RAM."""
    spark = (
        SparkSession.builder.appName("ExploreYellowTaxi")
        .master("local[*]")
        .config("spark.driver.memory", "2g")
        .config("spark.sql.shuffle.partitions", "8")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")
    return spark


def find_parquet_files(directory: Path) -> list[str]:
    """Lister les fichiers Parquet présents dans ``directory``."""
    if not directory.is_dir():
        raise FileNotFoundError(f"Dossier introuvable : {directory}")
    files = sorted(str(path) for path in directory.glob("*.parquet") if path.is_file())
    if not files:
        raise FileNotFoundError(f"Aucun fichier Parquet trouvé dans : {directory}")
    return files


def detect_column(columns: list[str], candidates: list[str]) -> str | None:
    """Rechercher une colonne réelle sans supposer une casse ou un préfixe fixe."""
    lower_map = {col.lower(): col for col in columns}
    for candidate in candidates:
        if candidate.lower() in lower_map:
            return lower_map[candidate.lower()]
    for col in columns:
        col_lower = col.lower()
        if any(candidate.lower() in col_lower for candidate in candidates):
            return col
    return None


def compute_null_counts(df: DataFrame, total_rows: int) -> None:
    """Calculer et afficher le nombre de valeurs nulles par colonne en une passe."""
    null_exprs = [
        F.sum(F.when(F.col(col_name).isNull(), 1).otherwise(0)).alias(col_name)
        for col_name in df.columns
    ]
    null_row = df.agg(*null_exprs).first()
    if null_row is None:
        return

    print("\n--- 9. Valeurs nulles par colonne ---")
    for col_name in df.columns:
        null_count = int(null_row[col_name] or 0)
        pct = (null_count / total_rows * 100.0) if total_rows > 0 else 0.0
        print(f"  - {col_name:<25} : {null_count:>10,} ({pct:6.2f} %)")


def main() -> int:
    """Exécuter l'exploration PySpark des trajets Yellow Taxi."""
    parquet_files = find_parquet_files(YELLOW_TAXI_DIR)
    print(f"Fichier(s) Parquet détecté(s) : {parquet_files}")

    spark = create_spark_session()
    try:
        df = spark.read.parquet(*parquet_files)

        print("\n--- 3. Schéma complet (printSchema) ---")
        df.printSchema()

        print("\n--- 4. Noms des colonnes ---")
        print(df.columns)

        print("\n--- 5. Aperçu des 10 premières lignes ---")
        df.show(10, truncate=False)

        total_rows = df.count()
        print(f"\n--- 6. Nombre total de lignes : {total_rows:,} ---")
        print(f"--- 7. Nombre de colonnes     : {len(df.columns)} ---")

        print("\n--- 8. Types de données ---")
        for col_name, dtype in df.dtypes:
            print(f"  - {col_name:<25} : {dtype}")

        compute_null_counts(df, total_rows)

        # Sélectionner uniquement les colonnes numériques pertinentes réellement présentes
        preferred_numeric = [
            "passenger_count",
            "trip_distance",
            "fare_amount",
            "extra",
            "mta_tax",
            "tip_amount",
            "tolls_amount",
            "improvement_surcharge",
            "congestion_surcharge",
            "Airport_fee",
            "cbd_congestion_fee",
            "total_amount",
        ]
        numeric_cols = [
            col for col in preferred_numeric if col in df.columns
        ]
        if not numeric_cols:
            numeric_cols = [
                col
                for col, dtype in df.dtypes
                if dtype in {"int", "bigint", "double", "float", "smallint"}
            ][:10]

        print("\n--- 10. Statistiques descriptives des principales colonnes numériques ---")
        if numeric_cols:
            df.select(*numeric_cols).summary(
                "count", "min", "25%", "50%", "75%", "max", "mean", "stddev"
            ).show(truncate=False)
        else:
            print("Aucune colonne numérique trouvée.")

        # Dates min et max de prise en charge
        pickup_col = detect_column(
            df.columns, ["tpep_pickup_datetime", "pickup_datetime"]
        )
        print("\n--- 11. Période de prise en charge ---")
        if pickup_col:
            bounds = df.agg(
                F.min(F.col(pickup_col)).alias("min_pickup"),
                F.max(F.col(pickup_col)).alias("max_pickup"),
            ).first()
            if bounds is not None:
                print(f"  Colonne utilisée : {pickup_col}")
                print(f"  Date minimale    : {bounds['min_pickup']}")
                print(f"  Date maximale    : {bounds['max_pickup']}")
        else:
            print("  Colonne de date de prise en charge introuvable.")

        # Valeurs distinctes de PULocationID et DOLocationID
        pu_col = detect_column(df.columns, ["PULocationID"])
        do_col = detect_column(df.columns, ["DOLocationID"])

        print("\n--- 12. Zones de prise en charge (PU) et de dépôt (DO) ---")
        for label, zone_col in [("Prise en charge", pu_col), ("Dépôt", do_col)]:
            if not zone_col:
                print(f"  {label} : colonne absente.")
                continue
            stats = df.agg(
                F.countDistinct(F.col(zone_col)).alias("distinct_count"),
                F.min(F.col(zone_col)).alias("min_id"),
                F.max(F.col(zone_col)).alias("max_id"),
            ).first()
            if stats is not None:
                print(
                    f"  {label} ({zone_col}) : "
                    f"{stats['distinct_count']} valeurs distinctes | "
                    f"min={stats['min_id']} | max={stats['max_id']}"
                )
            print(f"  Top 10 des zones les plus fréquentes ({zone_col}) :")
            (
                df.groupBy(zone_col)
                .count()
                .orderBy(F.desc("count"))
                .limit(10)
                .show(truncate=False)
            )

        return 0
    finally:
        spark.stop()


if __name__ == "__main__":
    try:
        sys.exit(main())
    except Exception as exc:
        print(f"Erreur lors de l'exploration Yellow Taxi : {exc}", file=sys.stderr)
        sys.exit(1)
