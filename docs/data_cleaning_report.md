# Étape 3B — Rapport de Nettoyage et de Préparation des Données

> **RAPPORT DE JALON — étape 3B.** RDD/SQL et MLlib sont maintenant réalisés. Chiffres historiques conservés ; la qualification des remplacements comme « atomiques » est nuancée dans la [consolidation](consolidation_step5.md).

**Projet :** Smart Mobility – Urban Taxi Demand Intelligence Platform  
**Date d'exécution :** 13 décembre 2026  
**Scripts exécutés :** `scripts/05_clean_yellow_taxi.py`, `scripts/06_prepare_taxi_zones.py`, `scripts/07_build_hourly_demand.py`  
**Environnement :** Windows, 8 Go RAM, PySpark `4.2.1` (`local[*]`, `spark.driver.memory=2g`, `spark.sql.shuffle.partitions=8`), GeoPandas `1.2.1`.

> **Intégrité des données brutes** : Aucun fichier de `data/raw/` n'a été modifié. Toutes les sorties ont été écrites de manière atomique (via `.tmp` puis remplacement) dans `data/processed/`.

---

## 1. Règles de nettoyage et de préparation appliquées

### A. `05_clean_yellow_taxi.py` (`data/processed/yellow_taxi_clean.parquet`)
1. **Périmètre temporel (octobre 2026 sur la prise en charge uniquement)** :
   - Conservation stricte de `2026-10-01 00:00:00 <= tpep_pickup_datetime < 2026-11-01 00:00:00`.
   - Aucun filtrage sur la borne supérieure de `tpep_dropoff_datetime` afin de préserver les courses commencées le 31 octobre et terminées le 1er novembre.
   - Garde-fous supplémentaires : exclusion des valeurs `NULL` sur `tpep_pickup_datetime` / `PULocationID` / `DOLocationID`, des identifiants hors `[1, 265]` et des durées strictement négatives (`dropoff < pickup`).
2. **Montants négatifs et extrêmes (valeurs originales préservées)** :
   - Conservation des `16 426` lignes à `total_amount < 0` avec l'indicateur `is_negative_amount`.
   - Détection des montants extrêmes (`total_amount > 500 $`) via `is_extreme_amount`.
   - Création des colonnes analytiques `total_amount_clean` et `fare_amount_clean`, neutralisées à `NULL` lorsque le montant est négatif ou extrême, tout en gardant intactes `total_amount` et `fare_amount`.
3. **Distances nulles et extrêmes (valeur originale préservée)** :
   - Conservation des courses à `trip_distance <= 0` avec l'indicateur `is_invalid_distance` et des courses `> 100 miles` avec `is_extreme_distance`.
   - Création de `trip_distance_clean` neutralisée à `NULL` lorsque `trip_distance` est `NULL`, `<= 0` ou `> 100`.
4. **Durées nulles, négatives ou extrêmes** :
   - Calcul de `duration_sec_raw` et création des indicateurs `is_invalid_duration` (`dropoff IS NULL` ou `duration_sec_raw <= 0`, couvrant notamment `VendorID = 7`) et `is_extreme_duration` (`> 10 800 s`, soit 3 heures).
   - Création de `duration_min_clean` neutralisée à `NULL` pour ces cas, sans jamais supprimer les prises en charge.
5. **Séparation des zones spéciales `264` et `265`** :
   - Toutes les courses d'octobre 2026 sont conservées dans `yellow_taxi_clean.parquet` (pour les flux OD et statistiques globales).
   - Ajout de `is_special_pu_zone`, `is_special_do_zone` et `is_valid_nyc_pu` (`~PULocationID.isin(264, 265)`), plus enrichissement par jointure broadcast avec le Lookup (`PU_Borough`, `PU_Zone`, `PU_ServiceZone`, `DO_Borough`, `DO_Zone`) et `is_ehail`.

### B. `06_prepare_taxi_zones.py` (`data/processed/taxi_zones_4326.geojson`)
- Lecture et contrôle d'unicité de `LocationID` dans le Lookup (`265` lignes) et le Shapefile (`263` polygones).
- Calcul des surfaces (`area_km2`) et centroïdes dans le CRS métrique/pieds d'origine (`EPSG:2263`), puis reprojection complète vers **`EPSG:4326` (WGS84)**.
- Jointure à gauche à partir du Lookup (`265` zones) : les zones spéciales `264` (`Unknown / N/A`) et `265` (`N/A / Outside of NYC`) sont préservées avec `geometry = None`, `has_geometry = False` et `is_special_zone = True`, sans aucune géométrie inventée.

### C. `07_build_hourly_demand.py` (`data/processed/hourly_demand.parquet`)
- Filtrage strict sur `is_valid_nyc_pu == True` (excluant `PULocationID` 264 et 265, tout en conservant leurs courses à destination de 265).
- Agrégation des courses observées par `(PULocationID, pickup_hour)`.
- Croisement complet avec les `263` zones géographiques NYC et le calendrier complet des **`744` heures d'octobre 2026** (`2026-10-01 00:00:00` → `2026-10-31 23:00:00`), avec **`pickup_count = 0`** explicite pour les créneaux sans course et indicateur `is_active_zone`.
- Ajout des variables temporelles : `pickup_date`, `year`, `month`, `day`, `hour`, `day_of_week` (ISO `1 = Lundi ... 7 = Dimanche`) et `is_weekend`.

---

## 2. Statistiques avant / après et contrôles obligatoires

### Contrôles `05_clean_yellow_taxi.py`

| Indicateur contrôlé | Valeur mesurée |
| :--- | ---: |
| **Lignes initiales (`raw`)** | `4 366 094` |
| **Lignes conservées (`yellow_taxi_clean.parquet`)** | `4 366 059` (`99.9992 %`) |
| **Lignes exclues au total** | `35` (`0.0008 %`) |
| — dont `tpep_pickup_datetime < 2026-10-01` | `5` (`1` en 2009 + `4` en sept. 2026) |
| — dont `tpep_pickup_datetime >= 2026-11-01` | `30` (1er au 6 nov. 2026) |
| — dont `pickup NULL` / `zone IDs invalides` / `durée négative` | `0` / `0` / `0` |
| **Plage `tpep_pickup_datetime` (clean)** | `2026-10-01 00:00:00` → `2026-10-31 23:59:59` |
| **Plage `tpep_dropoff_datetime` (clean)** | `2026-10-01 00:02:13` → `2026-11-02 17:26:55` |
| **Pickups géographiques NYC valides (`is_valid_nyc_pu`)** | `4 359 650` |
| **Pickups zones spéciales (`264` ou `265`)** | `6 409` |
| **Trajets pickup NYC valide + `DOLocationID = 265`** | `19 221` |
| **Lignes avec montant négatif conservées (`is_negative_amount`)** | `16 426` |
| **Montants extrêmes neutralisés (`total_amount > 500 $`)** | `90` (`16 516` `NULL` au total dans `total_amount_clean`) |
| **Distances nulles/<=0 conservées (`is_invalid_distance`)** | `153 865` |
| **Distances extrêmes neutralisées (`> 100 miles`)** | `173` (`154 038` `NULL` au total dans `trip_distance_clean`) |
| **Durées <= 0 neutralisées (`is_invalid_duration`)** | `53 807` |
| **Durées > 3 h neutralisées (`is_extreme_duration`)** | `905` (`54 712` `NULL` au total dans `duration_min_clean`) |
| **Valeurs `PU_Borough NULL` après jointure Lookup** | `0` |

### Contrôles `06_prepare_taxi_zones.py`

| Indicateur contrôlé | Valeur mesurée |
| :--- | ---: |
| **Zones Lookup en entrée** | `265` |
| **Polygones Shapefile en entrée (`EPSG:2263`)** | `263` |
| **Zones exportées dans `taxi_zones_4326.geojson` (`EPSG:4326`)** | `265` |
| **Zones géographiques avec géométrie valide** | `263` (`0` géométrie invalide après reprojection) |
| **Zones spéciales préservées sans géométrie (`264`, `265`)** | `2` (`has_geometry = False`) |
| **Écarts de libellés `Borough`/`Zone` entre Lookup et Shapefile** | `0` |

### Contrôles `07_build_hourly_demand.py`

| Indicateur contrôlé | Valeur mesurée |
| :--- | ---: |
| **Zones géographiques NYC utilisées** | `263` (dont `258` actives avec >= 1 départ en oct. 2026) |
| **Heures distinctes couvertes** | `744` (`2026-10-01 00:00:00` → `2026-10-31 23:00:00`) |
| **Lignes dans `hourly_demand.parquet`** | `195 672` (`263 × 744`) |
| **Créneaux à demande nulle (`pickup_count = 0`)** | `88 746` (dont `85 026` sur les `258` zones actives) |
| **Somme `pickup_count` agrégée** | `4 359 650` |
| **Pickups éligibles dans `yellow_taxi_clean.parquet`** | `4 359 650` |
| **Concordance exacte (`agrégé == éligible`)** | **OUI (écart = 0)** |
| **Métadonnées `Borough`/`Zone` nulles** | `0` |

---

## 3. Fichiers produits dans `data/processed/`

| Fichier / Dossier | Format | Taille sur disque | Contenu |
| :--- | :--- | ---: | :--- |
| `data/processed/yellow_taxi_clean.parquet` | Apache Parquet (Snappy, 4 partitions) | `141 289 356` octets (`134,74 MiB`) | `4 366 059` trajets × `46` colonnes (brutes intactes + flags + métriques nettoyées + Lookup PU/DO) |
| `data/processed/taxi_zones_4326.geojson` | GeoJSON (`EPSG:4326`) | `4 468 376` octets (`4,26 MiB`) | `265` zones (263 géométries WGS84 valides, surfaces `km²`, centroïdes, + 264/265 sans géométrie) |
| `data/processed/hourly_demand.parquet` | Apache Parquet (Snappy, 2 partitions) | `1 906 358` octets (`1,82 MiB`) | `195 672` lignes (`263 zones × 744 h`) × `22` colonnes, prêt pour Spark SQL et MLlib |

---

## 4. Problèmes rencontrés lors de l'exécution et corrections appliquées

1. **Interprétation de `"N/A"` par Pandas dans `06_prepare_taxi_zones.py`** : lors de la première exécution, `pd.read_csv()` convertissait la chaîne `"N/A"` des zones `264` et `265` en `None`/`NaN`. Corrigé en passant `keep_default_na=False` puis revalidé par une seconde exécution.
2. **Incompatibilité de `date_format(..., "u")` sous Spark 4.2.1 dans `05` et `07`** : Spark ≥ 3.0 lève `SparkUpgradeException` pour le motif `'u'`. Remplacé par l'expression arithmétique native `((F.dayofweek(...) + 5) % 7) + 1` produisant le jour ISO `1 = Lundi ... 7 = Dimanche`.
3. **Fonction SQL `timestamp_ntz(...)` non reconnue dans `07_build_hourly_demand.py`** : remplacé par le littéral SQL standard `TIMESTAMP '...'`, parfaitement aligné avec le type `timestamp` de `pickup_hour`.

---

## 5. Conclusion

Les trois scripts de l'étape 3B ont été exécutés avec succès jusqu'à leur terme, leurs sorties ont été relues et vérifiées, et tous les invariants de cohérence (`4 366 059` trajets nettoyés, `4 359 650` pickups géographiques concordant à l'unité près avec `hourly_demand.parquet`, `265` zones préservées dans `taxi_zones_4326.geojson`) sont validés. La base `data/processed/` est prête pour les étapes suivantes (RDD, Spark SQL, GraphX, MLlib, Streaming et Dashboard).
