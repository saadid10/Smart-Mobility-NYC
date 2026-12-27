# Étape 8B — Nettoyage des quatre saisons 2026

Périmètre discontinu : janvier, avril, juillet, octobre. Sortie versionnée : `data/processed/yellow_taxi_clean_2026_seasons_v1.parquet`. Aucune agrégation horaire, aucun lag ni entraînement.

| Mois | Bruts | Exclus | Conservés | Pickups géographiques | Zones PU spéciales | Taille nettoyée (octets) | Durée (s) |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 2026-01 | 3,724,889 | 8 | 3,724,881 | 3,718,951 | 5,930 | 119,957,583 | 44.41 |
| 2026-04 | 3,831,240 | 12 | 3,831,228 | 3,825,196 | 6,032 | 122,971,892 | 35.88 |
| 2026-07 | 3,530,109 | 47 | 3,530,062 | 3,523,862 | 6,200 | 114,716,153 | 52.30 |
| 2026-10 | 4,366,094 | 35 | 4,366,059 | 4,359,650 | 6,409 | 141,716,369 | 98.78 |

## Schéma et conversions

Les 20 colonnes communes gardent leurs types sources : timestamps Parquet `timestamp[us]` sans fuseau, zones `int32`, mesures `double`. `request_source` est absent en janvier et avril ; il devient une chaîne NULL typée dans ces mois, avec `request_source_available=false` et `is_ehail=NULL`. Aucune absence n'est remplacée par zéro. Les timestamps sont lus en Spark `TIMESTAMP_NTZ` avec session UTC et interprétés comme heures civiles de New York. Les champs `pickup_local_date`, `pickup_local_hour` et `civil_hour_id` sont dérivés sans décalage fixe.

## Contrôles quantitatifs

Le manifeste `_step8b_manifest.json` contient par mois : SHA-256 source, motifs d'exclusion (qui peuvent se chevaucher), valeurs NULL avant/après pour chaque colonne, doublons exacts constatés sans suppression, anomalies de montant, distance et durée, taille et SHA-256 de chaque part Parquet, temps et paramètres Spark. L'équation `bruts = exclus + conservés` est vérifiée avant publication et les comptes sont relus depuis les pieds Parquet. Les zones 264/265 sont conservées, mais exclues du compteur des pickups géographiques.

### Valeurs NULL

| Colonne | Janvier avant / après | Avril avant / après | Juillet avant / après | Octobre avant / après |
| --- | --- | --- | --- | --- |
| Airport_fee | 1088058 / 1088058 | 799786 / 799786 | 969727 / 969726 | 1324730 / 1324730 |
| DOLocationID | 0 / 0 | 0 / 0 | 0 / 0 | 0 / 0 |
| PULocationID | 0 / 0 | 0 / 0 | 0 / 0 | 0 / 0 |
| RatecodeID | 1088058 / 1088058 | 799786 / 799786 | 969727 / 969726 | 1324730 / 1324730 |
| VendorID | 0 / 0 | 0 / 0 | 0 / 0 | 0 / 0 |
| cbd_congestion_fee | 0 / 0 | 0 / 0 | 0 / 0 | 0 / 0 |
| congestion_surcharge | 1088058 / 1088058 | 799786 / 799786 | 969727 / 969726 | 1324730 / 1324730 |
| extra | 0 / 0 | 0 / 0 | 0 / 0 | 0 / 0 |
| fare_amount | 0 / 0 | 0 / 0 | 0 / 0 | 0 / 0 |
| improvement_surcharge | 0 / 0 | 0 / 0 | 0 / 0 | 0 / 0 |
| mta_tax | 0 / 0 | 0 / 0 | 0 / 0 | 0 / 0 |
| passenger_count | 1088058 / 1088058 | 799786 / 799786 | 969727 / 969726 | 1324730 / 1324730 |
| payment_type | 0 / 0 | 0 / 0 | 0 / 0 | 0 / 0 |
| request_source | 3724889 / 3724881 | 3831240 / 3831228 | 2560692 / 2560646 | 3041726 / 3041691 |
| request_source_available | 0 / 0 | 0 / 0 | 0 / 0 | 0 / 0 |
| store_and_fwd_flag | 1088058 / 1088058 | 799786 / 799786 | 969727 / 969726 | 1324730 / 1324730 |
| tip_amount | 0 / 0 | 0 / 0 | 0 / 0 | 0 / 0 |
| tolls_amount | 0 / 0 | 0 / 0 | 0 / 0 | 0 / 0 |
| total_amount | 0 / 0 | 0 / 0 | 0 / 0 | 0 / 0 |
| tpep_dropoff_datetime | 0 / 0 | 0 / 0 | 0 / 0 | 0 / 0 |
| tpep_pickup_datetime | 0 / 0 | 0 / 0 | 0 / 0 | 0 / 0 |
| trip_distance | 0 / 0 | 0 / 0 | 0 / 0 | 0 / 0 |

### 2026-01

Doublons exacts supplémentaires : 0. Motifs d'exclusion (chevauchements possibles) :

- pickup_null : 0
- pickup_before_month : 6
- pickup_after_month : 1
- invalid_zone_ids : 0
- negative_duration : 1

Anomalies conservées / neutralisées :

- is_negative_amount : 39,983
- is_extreme_amount : 84
- is_invalid_distance : 125,738
- is_extreme_distance : 162
- is_invalid_duration : 45,069
- is_extreme_duration : 1,755

### 2026-04

Doublons exacts supplémentaires : 0. Motifs d'exclusion (chevauchements possibles) :

- pickup_null : 0
- pickup_before_month : 11
- pickup_after_month : 1
- invalid_zone_ids : 0
- negative_duration : 0

Anomalies conservées / neutralisées :

- is_negative_amount : 14,874
- is_extreme_amount : 84
- is_invalid_distance : 93,515
- is_extreme_distance : 136
- is_invalid_duration : 49,511
- is_extreme_duration : 1,249

### 2026-07

Doublons exacts supplémentaires : 0. Motifs d'exclusion (chevauchements possibles) :

- pickup_null : 0
- pickup_before_month : 8
- pickup_after_month : 38
- invalid_zone_ids : 0
- negative_duration : 1

Anomalies conservées / neutralisées :

- is_negative_amount : 14,698
- is_extreme_amount : 136
- is_invalid_distance : 128,322
- is_extreme_distance : 172
- is_invalid_duration : 42,315
- is_extreme_duration : 1,002

### 2026-10

Doublons exacts supplémentaires : 0. Motifs d'exclusion (chevauchements possibles) :

- pickup_null : 0
- pickup_before_month : 5
- pickup_after_month : 30
- invalid_zone_ids : 0
- negative_duration : 0

Anomalies conservées / neutralisées :

- is_negative_amount : 16,426
- is_extreme_amount : 90
- is_invalid_distance : 153,865
- is_extreme_distance : 173
- is_invalid_duration : 53,807
- is_extreme_duration : 905

## Référence octobre

Contrôles attendus et vérifiés : 4 366 094 bruts, 4 366 059 conservés et 4 359 650 pickups géographiques. Les sorties historiques demeurent intactes.

## Commande

`.\.venv\Scripts\python.exe -B scripts\step8b_clean_multimonth.py`

## Suite

Examiner les anomalies et les NULL par mois avant toute étape 8C. Ne relier aucune fenêtre temporelle entre les mois manquants.
