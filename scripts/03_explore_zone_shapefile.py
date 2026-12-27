"""Étape 2.3 — Exploration géographique du Taxi Zone Shapefile avec GeoPandas.

Ce script charge le Shapefile officiel extrait dans ``data/raw/taxi_zone_shapefile/``,
contrôle le système de coordonnées (CRS), la validité des géométries, la
colonne de jointure avec le Lookup et les principales métriques spatiales.
"""

from __future__ import annotations

from pathlib import Path
import sys

import geopandas as gpd

SHAPEFILE_DIR = Path("data/raw/taxi_zone_shapefile")


def find_shapefile(directory: Path) -> Path:
    """Rechercher le fichier ``.shp`` dans ``directory`` (récursivement)."""
    if not directory.is_dir():
        raise FileNotFoundError(f"Dossier introuvable : {directory}")
    shp_files = sorted(path for path in directory.rglob("*.shp") if path.is_file())
    if not shp_files:
        raise FileNotFoundError(f"Aucun fichier .shp trouvé dans : {directory}")
    return shp_files[0]


def find_column_case_insensitive(columns: list[str], target: str) -> str | None:
    """Rechercher une colonne sans dépendre strictement de la casse."""
    for col_name in columns:
        if col_name.strip().lower() == target.lower():
            return col_name
    return None


def main() -> int:
    """Exécuter l'exploration géographique du Shapefile des zones TLC."""
    shp_path = find_shapefile(SHAPEFILE_DIR)
    print(f"Shapefile détecté : {shp_path}")

    gdf = gpd.read_file(shp_path)

    print("\n--- Colonnes et types ---")
    for col_name, dtype in gdf.dtypes.items():
        print(f"  - {col_name:<18} : {dtype}")

    print("\n--- 5 premières lignes (attributs + type de géométrie) ---")
    preview = gdf.drop(columns=[gdf.geometry.name]).head(5).copy()
    preview["geom_type"] = gdf.geometry.head(5).geom_type
    print(preview.to_string(index=False))

    print(f"\n--- Nombre total de géométries (lignes) : {len(gdf):,} ---")

    print("\n--- Système de coordonnées (CRS) ---")
    if gdf.crs is not None:
        print(f"  CRS       : {gdf.crs.name}")
        print(f"  EPSG      : {gdf.crs.to_epsg()}")
        print(f"  Projeté ? : {gdf.crs.is_projected}")
        if gdf.crs.axis_info:
            print(f"  Unité     : {gdf.crs.axis_info[0].unit_name}")
    else:
        print("  ATTENTION : Aucun CRS défini.")

    # Contrôle qualité des géométries
    null_geoms = int(gdf.geometry.isna().sum())
    empty_geoms = int(gdf.geometry.is_empty.sum())
    invalid_mask = ~gdf.geometry.is_valid
    invalid_geoms = int(invalid_mask.sum())

    print("\n--- Validité des géométries ---")
    print(f"  Géométries nulles    : {null_geoms:,}")
    print(f"  Géométries vides     : {empty_geoms:,}")
    print(f"  Géométries invalides : {invalid_geoms:,}")
    if invalid_geoms > 0:
        cols_to_show = [c for c in gdf.columns if c != gdf.geometry.name]
        print("  Détail des géométries invalides :")
        print(gdf.loc[invalid_mask, cols_to_show].to_string(index=False))

    # Vérification de l'identifiant de jointure avec le Lookup
    id_col = find_column_case_insensitive(list(gdf.columns), "LocationID")
    print("\n--- Identifiant de liaison avec le Lookup ---")
    if id_col:
        null_ids = int(gdf[id_col].isna().sum())
        distinct_ids = int(gdf[id_col].nunique(dropna=True))
        dup_counts = gdf[id_col].value_counts()
        duplicates = dup_counts[dup_counts > 1]
        print(f"  Colonne détectée       : {id_col}")
        print(f"  Identifiants null      : {null_ids:,}")
        print(f"  Identifiants distincts : {distinct_ids:,}")
        print(f"  Identifiants dupliqués : {len(duplicates):,}")
        if not duplicates.empty:
            print("  Détail des LocationID présents sur plusieurs lignes :")
            dup_rows = gdf[gdf[id_col].isin(duplicates.index)].drop(
                columns=[gdf.geometry.name]
            )
            print(dup_rows.to_string(index=False))
    else:
        print("  ATTENTION : Colonne LocationID introuvable dans le Shapefile.")

    # Informations géographiques générales
    print("\n--- Informations géographiques principales ---")
    print("  Répartition par type de géométrie :")
    for geom_type, count in gdf.geometry.geom_type.value_counts().items():
        print(f"    - {geom_type}: {count}")

    minx, miny, maxx, maxy = gdf.total_bounds
    print(f"  Emprise (total_bounds) : ({minx:.2f}, {miny:.2f}) -> ({maxx:.2f}, {maxy:.2f})")

    if gdf.crs is not None and gdf.crs.is_projected:
        areas = gdf.geometry.area
        print(
            f"  Surface (unités du CRS) : min={areas.min():,.2f} | "
            f"médiane={areas.median():,.2f} | max={areas.max():,.2f}"
        )

    return 0


if __name__ == "__main__":
    try:
        sys.exit(main())
    except Exception as exc:
        print(f"Erreur lors de l'exploration du Shapefile : {exc}", file=sys.stderr)
        sys.exit(1)
