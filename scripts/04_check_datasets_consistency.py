"""Étape 2.4 — Vérification diagnostique de cohérence entre les trois datasets.

Compare les identifiants de zones entre :
1. Yellow Taxi Trip Records (PULocationID et DOLocationID via PySpark)
2. Taxi Zone Lookup (LocationID via PySpark)
3. Taxi Zone Shapefile (LocationID via GeoPandas)

Ce script est strictement diagnostique : aucune ligne n'est modifiée ou supprimée.
"""

from __future__ import annotations

from pathlib import Path
import sys

import geopandas as gpd
from pyspark.sql import SparkSession
from pyspark.sql import functions as F

YELLOW_TAXI_DIR = Path("data/raw/yellow_taxi")
LOOKUP_DIR = Path("data/raw/taxi_zone_lookup")
SHAPEFILE_DIR = Path("data/raw/taxi_zone_shapefile")

# Zones TLC connues comme non rattachées à un polygone géographique classique
SPECIAL_TLC_ZONES = {
    264: "Unknown (zone inconnue / non géolocalisée)",
    265: "Outside of NYC / N/A (hors périmètre NYC)",
}


def create_spark_session() -> SparkSession:
    """Initialiser une SparkSession locale pour l'agrégation des IDs de zones."""
    spark = (
        SparkSession.builder.appName("CheckDatasetsConsistency")
        .master("local[*]")
        .config("spark.driver.memory", "2g")
        .config("spark.sql.shuffle.partitions", "8")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")
    return spark


def find_single_file(directory: Path, pattern: str, recursive: bool = False) -> Path:
    """Localiser un fichier correspondant à ``pattern`` dans ``directory``."""
    iterator = directory.rglob(pattern) if recursive else directory.glob(pattern)
    files = sorted(path for path in iterator if path.is_file())
    if not files:
        raise FileNotFoundError(f"Aucun fichier '{pattern}' trouvé dans : {directory}")
    return files[0]


def detect_column(columns: list[str], target: str) -> str:
    """Rechercher une colonne par correspondance insensible à la casse."""
    for col_name in columns:
        if col_name.strip().lower() == target.lower():
            return col_name
    raise KeyError(f"Colonne '{target}' introuvable parmi : {columns}")


def extract_trip_zone_counts(spark: SparkSession, parquet_dir: Path) -> tuple[dict[int, int], int, dict[int, int], int]:
    """Agréger les volumes de trajets par PULocationID et DOLocationID dans Spark.

    Retourne pour PU et DO un dictionnaire ``{location_id: trip_count}`` ainsi
    que le nombre éventuel de valeurs nulles. Seuls les ~265 totaux agrégés
    sont ramenés côté driver.
    """
    parquet_files = sorted(
        str(p) for p in parquet_dir.glob("*.parquet") if p.is_file()
    )
    if not parquet_files:
        raise FileNotFoundError(f"Aucun fichier Parquet dans : {parquet_dir}")

    df = spark.read.parquet(*parquet_files)
    pu_col = detect_column(df.columns, "PULocationID")
    do_col = detect_column(df.columns, "DOLocationID")

    def summarize_zone_col(col_name: str) -> tuple[dict[int, int], int]:
        rows = df.groupBy(col_name).count().collect()
        counts: dict[int, int] = {}
        null_count = 0
        for row in rows:
            val = row[col_name]
            cnt = int(row["count"])
            if val is None:
                null_count += cnt
            else:
                counts[int(val)] = cnt
        return counts, null_count

    pu_counts, pu_nulls = summarize_zone_col(pu_col)
    do_counts, do_nulls = summarize_zone_col(do_col)
    return pu_counts, pu_nulls, do_counts, do_nulls


def main() -> int:
    """Exécuter les contrôles croisés de cohérence entre les 3 datasets."""
    lookup_csv = find_single_file(LOOKUP_DIR, "*.csv")
    shapefile_path = find_single_file(SHAPEFILE_DIR, "*.shp", recursive=True)

    spark = create_spark_session()
    try:
        pu_counts, pu_nulls, do_counts, do_nulls = extract_trip_zone_counts(
            spark, YELLOW_TAXI_DIR
        )

        df_lookup = spark.read.csv(str(lookup_csv), header=True, inferSchema=True)
        l_id_col = detect_column(df_lookup.columns, "LocationID")
        l_borough_col = detect_column(df_lookup.columns, "Borough")
        l_zone_col = detect_column(df_lookup.columns, "Zone")

        lookup_rows = df_lookup.select(l_id_col, l_borough_col, l_zone_col).collect()
        lookup_meta: dict[int, tuple[str, str]] = {
            int(row[l_id_col]): (str(row[l_borough_col]), str(row[l_zone_col]))
            for row in lookup_rows
            if row[l_id_col] is not None
        }
    finally:
        spark.stop()

    gdf_shape = gpd.read_file(shapefile_path)
    s_id_col = detect_column(list(gdf_shape.columns), "LocationID")
    shape_ids_list = [int(v) for v in gdf_shape[s_id_col].dropna().tolist()]
    shape_ids = set(shape_ids_list)

    lookup_ids = set(lookup_meta.keys())
    pu_ids = set(pu_counts.keys())
    do_ids = set(do_counts.keys())
    taxi_all_ids = pu_ids | do_ids

    print("=== 1. VOLUMES D'IDENTIFIANTS DISTINCTS ===")
    print(f"  Taxi PULocationID distincts : {len(pu_ids):,} (nulls : {pu_nulls:,})")
    print(f"  Taxi DOLocationID distincts : {len(do_ids):,} (nulls : {do_nulls:,})")
    print(f"  Taxi PU U DO distincts      : {len(taxi_all_ids):,}")
    print(f"  Lookup LocationID distincts : {len(lookup_ids):,}")
    print(
        f"  Shapefile LocationID        : {len(shape_ids):,} distincts "
        f"(sur {len(shape_ids_list):,} géométries)"
    )

    # 2. Cohérence Taxi -> Lookup
    print("\n=== 2. COHÉRENCE TAXI -> LOOKUP ===")
    pu_not_in_lookup = sorted(pu_ids - lookup_ids)
    do_not_in_lookup = sorted(do_ids - lookup_ids)
    lookup_not_in_pu = sorted(lookup_ids - pu_ids)
    lookup_not_in_do = sorted(lookup_ids - do_ids)
    lookup_never_used = sorted(lookup_ids - taxi_all_ids)

    print(f"  PULocationID absents du Lookup : {pu_not_in_lookup if pu_not_in_lookup else 'Aucun'}")
    print(f"  DOLocationID absents du Lookup : {do_not_in_lookup if do_not_in_lookup else 'Aucun'}")
    print(f"  Zones Lookup absentes de PU ({len(lookup_not_in_pu)}) : {lookup_not_in_pu}")
    print(f"  Zones Lookup absentes de DO ({len(lookup_not_in_do)}) : {lookup_not_in_do}")
    print(f"  Zones Lookup jamais utilisées (ni PU ni DO) ({len(lookup_never_used)}) :")
    for zid in lookup_never_used:
        borough, zone = lookup_meta[zid]
        print(f"    - ID {zid}: {borough} / {zone}")

    # Signalement explicite des zones spéciales TLC dans les trajets
    print("\n--- Signalement des identifiants spéciaux dans Yellow Taxi ---")
    for special_id, desc in SPECIAL_TLC_ZONES.items():
        pu_vol = pu_counts.get(special_id, 0)
        do_vol = do_counts.get(special_id, 0)
        borough, zone = lookup_meta.get(special_id, ("Inconnu", "Inconnu"))
        print(
            f"  ID {special_id} [{borough} - {zone}] ({desc}) : "
            f"PU = {pu_vol:,} trajets | DO = {do_vol:,} trajets"
        )

    # 3. Cohérence Lookup <-> Shapefile
    print("\n=== 3. COHÉRENCE LOOKUP <-> SHAPEFILE ===")
    lookup_not_in_shape = sorted(lookup_ids - shape_ids)
    shape_not_in_lookup = sorted(shape_ids - lookup_ids)

    print(f"  IDs présents dans Lookup mais absents du Shapefile ({len(lookup_not_in_shape)}) :")
    for zid in lookup_not_in_shape:
        borough, zone = lookup_meta[zid]
        pu_vol = pu_counts.get(zid, 0)
        do_vol = do_counts.get(zid, 0)
        print(
            f"    - ID {zid}: {borough} / {zone} "
            f"(impact trajets : PU={pu_vol:,}, DO={do_vol:,})"
        )

    print(
        f"  IDs présents dans Shapefile mais absents du Lookup ({len(shape_not_in_lookup)}) : "
        f"{shape_not_in_lookup if shape_not_in_lookup else 'Aucun'}"
    )

    # 4. Zones communes entre les datasets
    print("\n=== 4. ZONES COMMUNES ENTRE LES FICHIERS ===")
    common_taxi_lookup = taxi_all_ids & lookup_ids
    common_lookup_shape = lookup_ids & shape_ids
    common_all_three = taxi_all_ids & lookup_ids & shape_ids
    taxi_not_in_shape = sorted(taxi_all_ids - shape_ids)

    print(f"  Zones communes Taxi (PU U DO) ∩ Lookup            : {len(common_taxi_lookup):,}")
    print(f"  Zones communes Lookup ∩ Shapefile                 : {len(common_lookup_shape):,}")
    print(f"  Zones communes aux 3 datasets (Taxi ∩ Lookup ∩ SHP): {len(common_all_three):,}")
    print(
        f"  IDs présents dans Taxi mais absents du Shapefile  : "
        f"{taxi_not_in_shape if taxi_not_in_shape else 'Aucun'}"
    )

    return 0


if __name__ == "__main__":
    try:
        sys.exit(main())
    except Exception as exc:
        print(f"Erreur lors de la vérification de cohérence : {exc}", file=sys.stderr)
        sys.exit(1)
