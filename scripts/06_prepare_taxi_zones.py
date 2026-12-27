"""Étape 3B.2 — Préparation et reprojection géographique des zones NYC TLC.

Ce script lit la table de correspondance CSV et le Shapefile officiel dans
``data/raw/``, vérifie les identifiants, calcule les centroïdes et surfaces,
reprojette les géométries de EPSG:2263 vers EPSG:4326 (WGS84), préserve les
zones spéciales 264 et 265 sans inventer de géométrie, puis exporte
``data/processed/taxi_zones_4326.geojson``.
"""

from __future__ import annotations

from pathlib import Path
import sys

import geopandas as gpd
import pandas as pd

RAW_LOOKUP_DIR = Path("data/raw/taxi_zone_lookup")
RAW_SHAPEFILE_DIR = Path("data/raw/taxi_zone_shapefile")
PROCESSED_DIR = Path("data/processed")
OUTPUT_GEOJSON = PROCESSED_DIR / "taxi_zones_4326.geojson"

SPECIAL_ZONE_IDS = {264, 265}
US_SURVEY_FOOT_TO_METER = 1200.0 / 3937.0


def find_input_files() -> tuple[Path, Path]:
    """Localiser le CSV Lookup et le fichier .shp dans ``data/raw/``."""
    csv_files = sorted(p for p in RAW_LOOKUP_DIR.glob("*.csv") if p.is_file())
    if not csv_files:
        raise FileNotFoundError(f"Aucun fichier CSV trouvé dans {RAW_LOOKUP_DIR}")

    shp_files = sorted(p for p in RAW_SHAPEFILE_DIR.rglob("*.shp") if p.is_file())
    if not shp_files:
        raise FileNotFoundError(f"Aucun fichier .shp trouvé dans {RAW_SHAPEFILE_DIR}")

    return csv_files[0], shp_files[0]


def main() -> int:
    """Préparer et exporter le référentiel géographique des zones en EPSG:4326."""
    lookup_csv, shp_path = find_input_files()

    df_lookup = pd.read_csv(lookup_csv, keep_default_na=False)
    gdf_shape = gpd.read_file(shp_path)

    # Contrôles d'intégrité initiaux
    if df_lookup["LocationID"].isna().any() or df_lookup["LocationID"].duplicated().any():
        raise ValueError("Identifiants LocationID invalides ou dupliqués dans le Lookup.")
    if gdf_shape["LocationID"].isna().any() or gdf_shape["LocationID"].duplicated().any():
        raise ValueError("Identifiants LocationID invalides ou dupliqués dans le Shapefile.")
    if (~gdf_shape.geometry.is_valid).any():
        raise ValueError("Géométries invalides détectées dans le Shapefile.")

    # Calcul des centroïdes et de la surface dans le CRS projeté d'origine (EPSG:2263)
    gdf_shape = gdf_shape.copy()
    gdf_shape["area_km2"] = (
        gdf_shape.geometry.area * (US_SURVEY_FOOT_TO_METER ** 2) / 1_000_000.0
    ).round(4)

    centroids_2263 = gpd.GeoSeries(gdf_shape.geometry.centroid, crs=gdf_shape.crs)
    centroids_4326 = centroids_2263.to_crs("EPSG:4326")
    gdf_shape["centroid_lon"] = centroids_4326.x.round(6)
    gdf_shape["centroid_lat"] = centroids_4326.y.round(6)

    # Reprojection des polygones vers WGS84 (EPSG:4326) pour la cartographie web
    gdf_4326 = gdf_shape.to_crs("EPSG:4326")

    # Vérifier d'éventuels écarts de libellés entre Lookup et Shapefile
    merged_names = df_lookup.merge(
        gdf_4326[["LocationID", "borough", "zone"]],
        on="LocationID",
        how="inner",
    )
    diff_zones = merged_names[
        (merged_names["Borough"] != merged_names["borough"])
        | (merged_names["Zone"] != merged_names["zone"])
    ]

    # Jointure complète à partir du Lookup (265 zones) :
    # le Lookup fait foi pour Borough, Zone et service_zone, tandis que
    # les zones 264 et 265 conservent geometry=None sans géométrie inventée.
    gdf_joined = df_lookup.merge(
        gdf_4326[
            ["LocationID", "area_km2", "centroid_lon", "centroid_lat", "geometry"]
        ],
        on="LocationID",
        how="left",
    )
    gdf_out = gpd.GeoDataFrame(gdf_joined, geometry="geometry", crs="EPSG:4326")
    gdf_out["has_geometry"] = gdf_out.geometry.notna()
    gdf_out["is_special_zone"] = gdf_out["LocationID"].isin(SPECIAL_ZONE_IDS)
    gdf_out = gdf_out.sort_values("LocationID").reset_index(drop=True)

    # Écriture atomique du GeoJSON
    OUTPUT_GEOJSON.parent.mkdir(parents=True, exist_ok=True)
    tmp_geojson = OUTPUT_GEOJSON.with_name(OUTPUT_GEOJSON.name + ".tmp")
    if tmp_geojson.exists():
        tmp_geojson.unlink()
    gdf_out.to_file(tmp_geojson, driver="GeoJSON")
    tmp_geojson.replace(OUTPUT_GEOJSON)

    # Relecture de contrôle
    gdf_check = gpd.read_file(OUTPUT_GEOJSON)
    with_geom = int(gdf_check.geometry.notna().sum())
    without_geom = int(gdf_check.geometry.isna().sum())
    invalid_after = int((~gdf_check.loc[gdf_check.geometry.notna()].geometry.is_valid).sum())

    print("=== CONTRÔLES ÉTAPE 3B.2 — TAXI ZONES EPSG:4326 ===")
    print(f"Sortie écrite                  : {OUTPUT_GEOJSON}")
    print(f"Taille du fichier              : {OUTPUT_GEOJSON.stat().st_size:,} octets")
    print(f"Zones Lookup en entrée         : {len(df_lookup):,}")
    print(f"Polygones Shapefile en entrée  : {len(gdf_shape):,} (CRS origine : {gdf_shape.crs.to_epsg()})")
    print(f"Zones écrites dans GeoJSON     : {len(gdf_check):,} (CRS sortie : {gdf_check.crs.to_epsg()})")
    print(f"Zones avec géométrie valide    : {with_geom:,} (invalides après reprojection : {invalid_after:,})")
    print(f"Zones spéciales sans géométrie : {without_geom:,}")
    print(f"Écarts de libellés Lookup/SHP  : {len(diff_zones):,}")
    if len(diff_zones) > 0:
        print(diff_zones[["LocationID", "Borough", "borough", "Zone", "zone"]].to_string(index=False))

    print("\n--- Détail des zones sans géométrie préservées ---")
    print(
        gdf_check.loc[~gdf_check["has_geometry"], ["LocationID", "Borough", "Zone", "service_zone", "has_geometry", "is_special_zone"]].to_string(index=False)
    )

    return 0


if __name__ == "__main__":
    try:
        sys.exit(main())
    except Exception as exc:
        print(f"Erreur dans 06_prepare_taxi_zones.py : {exc}", file=sys.stderr)
        sys.exit(1)
