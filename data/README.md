# Documentation des Données — Smart Mobility NYC

Ce dossier contient les données brutes officielles (**immutables**) et les données transformées produites aux étapes 3 à 5 du projet **Smart Mobility – Urban Taxi Demand Intelligence Platform**.

> **Mise à jour documentaire — 14 décembre 2026.** L'inventaire brut ci-dessous est celui de l'acquisition. Les étapes 1–5 sont réalisées ; les sorties préparées et leurs limites figurent dans la [consolidation](../docs/consolidation_step5.md). Les 263 zones géographiques TLC incluent EWR/Newark ; les zones 264/265 n'ont pas de géométrie.

> **Règle d'intégrité** : Les fichiers situés dans `data/raw/` ne doivent jamais être modifiés ni écrasés. Toutes les transformations et agrégations ultérieures devront être écrites dans `data/processed/`.

---

## Inventaire des datasets (Étape 1)

| Dataset | Nom du fichier | Source officielle | Format | Période / Date de référence | Taille téléchargée | Rôle dans le projet |
| :--- | :--- | :--- | :--- | :--- | :--- | :--- |
| **1. Yellow Taxi Trip Records** | `raw/yellow_taxi/yellow_tripdata_2026-10.parquet` | [NYC TLC Trip Record Data](https://www.nyc.gov/site/tlc/about/tlc-trip-record-data.page) ([lien direct](https://d37ci6vzurychx.cloudfront.net/trip-data/yellow_tripdata_2026-10.parquet)) | Apache Parquet | Octobre 2026 (`2026-10`, publié le 7 déc. 2026) | 71,56 MiB (`75 037 842` octets) | Dataset principal : enregistrements individuels de trajets (horodatages prise en charge/dépôt, `PULocationID`, `DOLocationID`, distance, montants, nombre de passagers). Sert à agréger la demande par zone et par heure et à entraîner les modèles ML. |
| **2. Taxi Zone Lookup** | `raw/taxi_zone_lookup/taxi_zone_lookup.csv` | [NYC TLC Trip Record Data](https://www.nyc.gov/site/tlc/about/tlc-trip-record-data.page) ([lien direct](https://d37ci6vzurychx.cloudfront.net/misc/taxi_zone_lookup.csv)) | CSV (UTF-8) | Référentiel TLC (modifié le 22 fév. 2024) | 12,04 KiB (`12 331` octets) | Table de correspondance reliant `LocationID` (`1` à `265`) aux attributs descriptifs : `Borough`, `Zone` et `service_zone`. |
| **3. Taxi Zone Shapefile** | `raw/taxi_zone_shapefile/taxi_zones.zip` (extrait dans `taxi_zones/`) | [NYC TLC Trip Record Data](https://www.nyc.gov/site/tlc/about/tlc-trip-record-data.page) ([lien direct](https://d37ci6vzurychx.cloudfront.net/misc/taxi_zones.zip)) | Archive ZIP / ESRI Shapefile (`.shp`, `.shx`, `.dbf`, `.prj`, `.cpg`) | Référentiel géographique TLC (modifié le 19 fév. 2026) | Archive : 998,61 KiB (`1 022 574` octets) — `.shp` extrait : 1,51 MiB (`1 586 264` octets) | Géométries vectorielles des zones de taxi de New York City pour la cartographie choroplèthe et la visualisation interactive dans le futur dashboard. |

---

## Détails techniques vérifiés

### 1. Yellow Taxi Trip Records (`yellow_tripdata_2026-10.parquet`)
- **Volume** : `4 366 094` trajets répartis sur `5` row groups.
- **Schéma (21 colonnes)** :
  - `VendorID` (`int32`)
  - `tpep_pickup_datetime` (`timestamp[us]`)
  - `tpep_dropoff_datetime` (`timestamp[us]`)
  - `passenger_count` (`int64`)
  - `trip_distance` (`double`)
  - `RatecodeID` (`int64`)
  - `store_and_fwd_flag` (`large_string`)
  - `PULocationID` (`int32`)
  - `DOLocationID` (`int32`)
  - `payment_type` (`int64`)
  - `fare_amount` (`double`)
  - `extra` (`double`)
  - `mta_tax` (`double`)
  - `tip_amount` (`double`)
  - `tolls_amount` (`double`)
  - `improvement_surcharge` (`double`)
  - `total_amount` (`double`)
  - `congestion_surcharge` (`double`)
  - `Airport_fee` (`double`)
  - `cbd_congestion_fee` (`double`)
  - `request_source` (`large_string`)

### 2. Taxi Zone Lookup (`taxi_zone_lookup.csv`)
- **Volume** : `265` zones.
- **Colonnes** : `LocationID`, `Borough`, `Zone`, `service_zone`.

### 3. Taxi Zone Shapefile (`taxi_zones/`)
- **Composants présents et non vides** :
  - `taxi_zones.shp` (`1 586 264` octets)
  - `taxi_zones.dbf` (`59 927` octets)
  - `taxi_zones.shx` (`2 204` octets)
  - `taxi_zones.prj` (`565` octets)
  - `taxi_zones.cpg` (`5` octets)

---

## Organisation des sous-dossiers

- `data/raw/` : Données officielles téléchargées par `scripts/download_data.py` (lecture seule).
- `data/processed/` : Contient les trajets nettoyés, le GeoJSON, la grille horaire, les prédictions, le modèle MLlib et son archive pré-correction. Voir l'[inventaire consolidé](../docs/consolidation_step5.md).
