# Rapport d'Exploration Technique des Données (Étape 2)

> **RAPPORT HISTORIQUE — étape 2.** Les prochaines étapes mentionnées ont depuis été réalisées jusqu'au MLlib. Observations conservées à leur date. Voir la [consolidation](consolidation_step5.md).

**Projet** : Smart Mobility – Urban Taxi Demand Intelligence Platform  
**Date d'exécution** : 9 décembre 2026  
**Sources des résultats** : Exécution réelle des scripts `01_explore_yellow_taxi.py`, `02_explore_zone_lookup.py`, `03_explore_zone_shapefile.py` et `04_check_datasets_consistency.py`.

---

## 1. Environnement technique et versions

- **Système d'exploitation** : `Windows-10-10.0.26100-SP0` (8 Go de RAM, sans cluster Hadoop).
- **Python** : `3.11.9`
- **Java** : `17.0.12` (`2024-07-16 LTS`)
- **Configuration Spark** : mode local `local[*]`, `spark.driver.memory = 2g` (ou `1g` pour le Lookup), `spark.sql.shuffle.partitions = 8` (ou `4` pour le Lookup).
- **Bibliothèques vérifiées** :
  - `pyspark` : `4.2.1`
  - `pandas` : `2.2.3`
  - `pyarrow` : `24.0.0`
  - `geopandas` : `1.2.1` *(installé durant cette étape et ajouté à `requirements.txt`)*
  - `shapely` : `2.2.0`
  - `pyogrio` : `0.13.0`
  - `pyproj` : `3.7.2`

---

## 2. Présentation des trois fichiers réellement trouvés

| Dataset | Chemin relatif vérifié | Format | Taille | Volume |
| :--- | :--- | :--- | :--- | :--- |
| **Yellow Taxi Trip Records** | `data/raw/yellow_taxi/yellow_tripdata_2026-10.parquet` | Apache Parquet | `75 037 842` octets (`71,56 MiB`) | `4 366 094` lignes × `21` colonnes |
| **Taxi Zone Lookup** | `data/raw/taxi_zone_lookup/taxi_zone_lookup.csv` | CSV (UTF-8) | `12 331` octets (`12,04 KiB`) | `265` lignes × `4` colonnes |
| **Taxi Zone Shapefile** | `data/raw/taxi_zone_shapefile/taxi_zones/taxi_zones.shp` *(+ `.dbf`, `.shx`, `.prj`, `.cpg`)* | ESRI Shapefile | `1 586 264` octets (`.shp`) | `263` géométries × `7` colonnes |

---

## 3. Schéma et colonnes du Yellow Taxi (`yellow_tripdata_2026-10.parquet`)

Lecture effectuée via PySpark sans conversion en Pandas ni `collect()` global.

| # | Colonne | Type Spark | Valeurs nulles | % nulles |
| ---: | :--- | :--- | ---: | ---: |
| 1 | `VendorID` | `int` | `0` | `0.00 %` |
| 2 | `tpep_pickup_datetime` | `timestamp_ntz` | `0` | `0.00 %` |
| 3 | `tpep_dropoff_datetime` | `timestamp_ntz` | `0` | `0.00 %` |
| 4 | `passenger_count` | `bigint` | `1 324 730` | `30.34 %` |
| 5 | `trip_distance` | `double` | `0` | `0.00 %` |
| 6 | `RatecodeID` | `bigint` | `1 324 730` | `30.34 %` |
| 7 | `store_and_fwd_flag` | `string` | `1 324 730` | `30.34 %` |
| 8 | `PULocationID` | `int` | `0` | `0.00 %` |
| 9 | `DOLocationID` | `int` | `0` | `0.00 %` |
| 10 | `payment_type` | `bigint` | `0` | `0.00 %` |
| 11 | `fare_amount` | `double` | `0` | `0.00 %` |
| 12 | `extra` | `double` | `0` | `0.00 %` |
| 13 | `mta_tax` | `double` | `0` | `0.00 %` |
| 14 | `tip_amount` | `double` | `0` | `0.00 %` |
| 15 | `tolls_amount` | `double` | `0` | `0.00 %` |
| 16 | `improvement_surcharge` | `double` | `0` | `0.00 %` |
| 17 | `total_amount` | `double` | `0` | `0.00 %` |
| 18 | `congestion_surcharge` | `double` | `1 324 730` | `30.34 %` |
| 19 | `Airport_fee` | `double` | `1 324 730` | `30.34 %` |
| 20 | `cbd_congestion_fee` | `double` | `0` | `0.00 %` |
| 21 | `request_source` | `string` | `3 041 726` | `69.67 %` |

> **Remarque sur l'évolution du schéma** : le fichier 2026-10 inclut deux colonnes récentes (`cbd_congestion_fee` et `request_source`) absentes des schémas TLC plus anciens.

---

## 4. Statistiques observées sur Yellow Taxi

### Période de prise en charge (`tpep_pickup_datetime`)
- **Date minimale observée** : `2009-01-01 14:42:52`
- **Date maximale observée** : `2026-11-06 22:34:43`

### Statistiques descriptives des principales variables numériques

| Colonne | `count` | `min` | `25%` | `50%` | `75%` | `max` | `mean` | `stddev` |
| :--- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| `passenger_count` | `3 041 364` | `0` | `1` | `1` | `1` | `9` | `1.23` | `0.61` |
| `trip_distance` | `4 366 094` | `0.0` | `1.07` | `1.96` | `4.15` | `234 596.86` | `4.66` | `411.37` |
| `fare_amount` | `4 366 094` | `-820.0` | `10.70` | `17.70` | `29.18` | `8 888.88` | `22.89` | `19.34` |
| `extra` | `4 366 094` | `-60.0` | `0.0` | `0.0` | `2.5` | `47.55` | `1.15` | `1.78` |
| `mta_tax` | `4 366 094` | `-0.5` | `0.5` | `0.5` | `0.5` | `61.5` | `0.49` | `0.09` |
| `tip_amount` | `4 366 094` | `-95.0` | `0.0` | `2.0` | `4.0` | `900.0` | `2.82` | `4.08` |
| `tolls_amount` | `4 366 094` | `-74.96` | `0.0` | `0.0` | `0.0` | `101.29` | `0.63` | `2.34` |
| `improvement_surcharge` | `4 366 094` | `-1.0` | `1.0` | `1.0` | `1.0` | `2.5` | `0.99` | `0.13` |
| `congestion_surcharge` | `3 041 364` | `-2.5` | `2.5` | `2.5` | `2.5` | `2.5` | `2.31` | `0.71` |
| `Airport_fee` | `3 041 364` | `-2.0` | `0.0` | `0.0` | `0.0` | `27.0` | `0.18` | `0.60` |
| `cbd_congestion_fee` | `4 366 094` | `-0.75` | `0.75` | `0.75` | `0.75` | `0.75` | `0.56` | `0.33` |
| `total_amount` | `4 366 094` | `-828.0` | `18.37` | `25.31` | `37.40` | `8 904.84` | `31.96` | `23.19` |

### Zones de prise en charge (`PULocationID`) et de dépôt (`DOLocationID`)
- **`PULocationID`** : `260` valeurs distinctes (`min = 1`, `max = 265`). Top 3 : `237` (`203 041`), `236` (`181 329`), `161` (`172 034`).
- **`DOLocationID`** : `260` valeurs distinctes (`min = 1`, `max = 265`). Top 3 : `236` (`182 551`), `237` (`180 953`), `161` (`143 342`).

---

## 5. Structure du Lookup (`taxi_zone_lookup.csv`)

- **Colonnes et types** : `LocationID` (`integer`), `Borough` (`string`), `Zone` (`string`), `service_zone` (`string`).
- **Nombre de zones** : `265` lignes, `265` identifiants distincts (`1` à `265`, sans trou, sans doublon et sans valeur nulle sur `LocationID` ni `Zone`).
- **Valeurs distinctes et répartition par `Borough` (8 valeurs)** :
  - `Manhattan` : `69`
  - `Queens` : `69`
  - `Brooklyn` : `61`
  - `Bronx` : `43`
  - `Staten Island` : `20`
  - `EWR` : `1` (`LocationID = 1`, Newark Airport)
  - `Unknown` : `1` (`LocationID = 264`)
  - `N/A` : `1` (`LocationID = 265`, Outside of NYC)

---

## 6. Informations géographiques du Shapefile (`taxi_zones.shp`)

- **Colonnes et types** : `OBJECTID` (`int32`), `Shape_Leng` (`float64`), `Shape_Area` (`float64`), `zone` (`object`), `LocationID` (`int32`), `borough` (`object`), `geometry` (`geometry`).
- **Volume et types de géométries** : `263` lignes (`240` `Polygon`, `23` `MultiPolygon`).
- **Système de coordonnées (CRS)** : `NAD83 / New York Long Island (ftUS)` — `EPSG:2263` (CRS projeté, unité : `US survey foot`).
- **Qualité géométrique** : `0` géométrie nulle, `0` géométrie vide, `0` géométrie invalide.
- **Clé de jointure (`LocationID`)** : présente, `0` valeur nulle, `263` identifiants distincts, `0` doublon.
- **Emprise et surfaces (en unités du CRS `EPSG:2263`)** :
  - `total_bounds` : `(913175.11, 120121.88) -> (1067382.51, 272844.29)`
  - Surface : `min = 639 620.23`, `médiane = 23 034 260.91`, `max = 211 512 496.38`

---

## 7. Résultats de cohérence entre les trois datasets

- **Yellow Taxi vs Lookup** :
  - `0` identifiant `PULocationID` ou `DOLocationID` absent du Lookup (`260 / 260` retrouvés).
  - `5` zones du Lookup ne figurent dans aucun trajet (`PU` ou `DO`) en octobre 2026 :
    - `103`, `104`, `105` : `Manhattan / Governor's Island/Ellis Island/Liberty Island` (îles non desservies par la route)
    - `110` : `Staten Island / Great Kills Park`
    - `199` : `Bronx / Rikers Island`
- **Signalement des zones spéciales TLC (non géographiques)** :
  - `ID 264` (`Unknown / N/A`) : `4 408` trajets en prise en charge (`PU`) et `4 979` en dépôt (`DO`).
  - `ID 265` (`N/A / Outside of NYC`) : `2 002` trajets en prise en charge (`PU`) et `20 781` en dépôt (`DO`).
- **Lookup vs Shapefile** :
  - `263` zones communes (`0` ID du Shapefile absent du Lookup).
  - `2` IDs du Lookup absents du Shapefile : `264` (`Unknown`) et `265` (`Outside of NYC`), ce qui est normal puisqu'ils ne correspondent à aucun polygone géographique NYC.
- **Intersection globale des trois datasets (`Taxi ∩ Lookup ∩ Shapefile`)** : **`258` zones communes** exploitables pour la cartographie.

---

## 8. Problèmes et particularités détectés

1. **Dates hors mois cible (`2026-10`)** : `tpep_pickup_datetime` s'étend de `2009-01-01 14:42:52` à `2026-11-06 22:34:43`. Un filtrage temporel sur octobre 2026 sera nécessaire à l'étape 3.
2. **Horodatages identiques (`pickup == dropoff`)** : observé sur plusieurs trajets dès les 10 premières lignes (notamment `VendorID = 7`, par ex. `2026-10-08 18:30:10` à `18:30:10` avec `trip_distance = 7.98`). La durée de trajet et sa cohérence devront être contrôlées.
3. **Valeurs nulles corrélées (`30,34 %`)** : `1 324 730` lignes ont simultanément `NULL` sur `passenger_count`, `RatecodeID`, `store_and_fwd_flag`, `congestion_surcharge` et `Airport_fee` ; `request_source` est nulle à `69,67 %`.
4. **Valeurs financières négatives et aberrantes** : présence de montants négatifs (`fare_amount` min `-820.0`, `total_amount` min `-828.0`, `tip_amount` min `-95.0`) et de valeurs extrêmes (`trip_distance` max `234 596.86` miles, `fare_amount` max `8 888.88`).
5. **CRS du Shapefile (`EPSG:2263`)** : exprimé en pieds (`US survey foot`). Une reprojection vers `EPSG:4326` (WGS84) sera nécessaire pour l'affichage sur des cartes web interactives.
6. **Dépendance manquante initialement** : `geopandas` n'était pas installé dans l'environnement Python ; il a été installé (`1.2.1`) et ajouté à `requirements.txt`.

---

## 9. Conclusion sur la préparation de l'étape suivante

La base de données brute est **complète, lisible en PySpark local sur 8 Go de RAM et référentiellement cohérente** (`100 %` des trajets sont reliés au Lookup, `258` zones actives disposent d'une géométrie valide sans doublon ni défaut topologique).  
L'étape 3 (nettoyage, filtrage temporel et préparation des features par zone et par heure dans `data/processed/`) peut démarrer sur des bases saines en traitant explicitement les dates hors période, les durées nulles/aberrantes, les montants négatifs, les distances extrêmes et les zones spéciales `264`/`265`.
