"""Étape 2.2 — Exploration technique de la table Taxi Zone Lookup avec PySpark.

Ce script lit le fichier CSV officiel dans ``data/raw/taxi_zone_lookup/``,
détecte dynamiquement les colonnes clés (LocationID, Borough, Zone) et vérifie
les effectifs par borough ainsi que les identifiants manquants ou dupliqués.
"""

from __future__ import annotations

from pathlib import Path
import sys

from pyspark.sql import SparkSession
from pyspark.sql import functions as F

LOOKUP_DIR = Path("data/raw/taxi_zone_lookup")


def create_spark_session() -> SparkSession:
    """Initialiser une SparkSession locale légère."""
    spark = (
        SparkSession.builder.appName("ExploreZoneLookup")
        .master("local[*]")
        .config("spark.driver.memory", "1g")
        .config("spark.sql.shuffle.partitions", "4")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")
    return spark


def find_lookup_csv(directory: Path) -> Path:
    """Localiser le fichier CSV Lookup dans ``directory``."""
    if not directory.is_dir():
        raise FileNotFoundError(f"Dossier introuvable : {directory}")
    csv_files = sorted(path for path in directory.glob("*.csv") if path.is_file())
    if not csv_files:
        raise FileNotFoundError(f"Aucun fichier CSV trouvé dans : {directory}")
    return csv_files[0]


def find_column_case_insensitive(columns: list[str], target: str) -> str | None:
    """Rechercher un nom de colonne sans dépendre strictement de la casse."""
    for col_name in columns:
        if col_name.strip().lower() == target.lower():
            return col_name
    return None


def main() -> int:
    """Exécuter l'exploration du fichier Taxi Zone Lookup."""
    csv_path = find_lookup_csv(LOOKUP_DIR)
    print(f"Fichier Lookup détecté : {csv_path}")

    spark = create_spark_session()
    try:
        df = spark.read.csv(str(csv_path), header=True, inferSchema=True)

        print("\n--- Schéma complet (printSchema) ---")
        df.printSchema()

        print("\n--- Noms des colonnes ---")
        print(df.columns)

        print("\n--- 10 premières lignes ---")
        df.show(10, truncate=False)

        total_rows = df.count()
        print(f"\n--- Nombre total de lignes / zones : {total_rows:,} ---")

        # Vérifier la présence des colonnes principales sans supposer leur casse exacte
        id_col = find_column_case_insensitive(df.columns, "LocationID")
        borough_col = find_column_case_insensitive(df.columns, "Borough")
        zone_col = find_column_case_insensitive(df.columns, "Zone")

        print("\n--- Vérification des colonnes attendues ---")
        print(f"  LocationID : {id_col or 'ABSENTE'}")
        print(f"  Borough    : {borough_col or 'ABSENTE'}")
        print(f"  Zone       : {zone_col or 'ABSENTE'}")

        if borough_col:
            print(f"\n--- Valeurs distinctes de {borough_col} ---")
            df.select(borough_col).distinct().orderBy(borough_col).show(
                50, truncate=False
            )

            print(f"\n--- Nombre de zones par {borough_col} ---")
            (
                df.groupBy(borough_col)
                .count()
                .orderBy(F.desc("count"))
                .show(50, truncate=False)
            )

        if id_col:
            missing_ids = df.filter(
                F.col(id_col).isNull() | (F.trim(F.col(id_col).cast("string")) == "")
            ).count()
            distinct_ids = df.select(id_col).distinct().count()

            duplicates = df.groupBy(id_col).count().filter(F.col("count") > 1)
            duplicate_count = duplicates.count()

            print(f"\n--- Contrôle d'intégrité sur {id_col} ---")
            print(f"  Identifiants distincts : {distinct_ids:,}")
            print(f"  Identifiants manquants : {missing_ids:,}")
            print(f"  Identifiants dupliqués : {duplicate_count:,}")
            if duplicate_count > 0:
                duplicates.show(20, truncate=False)

            bounds = df.agg(
                F.min(F.col(id_col)).alias("min_id"),
                F.max(F.col(id_col)).alias("max_id"),
            ).first()
            if bounds is not None and bounds["min_id"] is not None:
                min_id = int(bounds["min_id"])
                max_id = int(bounds["max_id"])
                present_ids = {
                    int(row[id_col])
                    for row in df.select(id_col).dropna().distinct().collect()
                }
                gaps = sorted(set(range(min_id, max_id + 1)) - present_ids)
                print(f"  Plage des IDs          : {min_id} .. {max_id}")
                print(f"  Trous dans la séquence : {gaps if gaps else 'Aucun'}")

        if zone_col:
            missing_zones = df.filter(
                F.col(zone_col).isNull() | (F.trim(F.col(zone_col)) == "")
            ).count()
            print(f"\n--- Valeurs manquantes dans {zone_col} : {missing_zones:,} ---")

        return 0
    finally:
        spark.stop()


if __name__ == "__main__":
    try:
        sys.exit(main())
    except Exception as exc:
        print(f"Erreur lors de l'exploration du Lookup : {exc}", file=sys.stderr)
        sys.exit(1)
