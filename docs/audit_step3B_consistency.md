# Audit Complémentaire de Cohérence — Étape 3A vs Étape 3B

> **AUDIT HISTORIQUE — étape 3B.** Le verdict concerne ce jalon, sans certifier tous les futurs usages temporels ou opérationnels. Étape 4 désormais réalisée. Voir la [consolidation](consolidation_step5.md).

**Date de l'audit :** 13 décembre 2026  
**Mode :** Lecture seule (*Read-Only*), aucune modification de scripts ni de données (`data/raw/` et `data/processed/` intacts).  
**Sources comparées :**
- Brut (`3A`) : `data/raw/yellow_taxi/yellow_tripdata_2026-10.parquet` (`4 366 094` lignes) et `docs/diagnostic_anomalies_etape_3A.md`
- Nettoyé (`3B`) : `data/processed/yellow_taxi_clean.parquet` (`4 366 059` lignes) et `docs/data_cleaning_report.md`

---

## 1. Tableau comparatif global (`3A` brut vs `3B` nettoyé)

| Indicateur | Diagnostic `3A` (brut, `4 366 094` lignes) | Nettoyé `3B` (oct. 2026, `4 366 059` lignes) | Écart (`3A - 3B` ou interne) | Cause exacte vérifiée |
| :--- | ---: | ---: | ---: | :--- |
| **Total lignes** | `4 366 094` | `4 366 059` | `-35` | Exclusion des `35` trajets hors octobre 2026 (`5` avant, `30` après). |
| **Durées `<= 0 s`** | `53 808` | `53 807` (`is_invalid_duration`) | **`-1`** | `1` course du `2026-11-01` à durée `0 s` exclue avec les 35 lignes hors octobre. |
| **Durées `> 3 h` (`10 800 s`)** | `912` | `905` (`is_extreme_duration`) | **`-7`** | `7` courses du `1er` au `3 novembre 2026` (`> 3 h`) exclues avec les 35 lignes hors octobre. |
| **Total `duration_min_clean IS NULL`** | — | `54 712` | `53 807 + 905` | Union exacte et disjointe (`chevauchement = 0`) de `is_invalid_duration` et `is_extreme_duration`. |
| **Montants `total_amount < 0`** | `16 426` | `16 426` (`is_negative_amount`) | `0` | Aucune des 35 lignes exclues n'avait `total_amount < 0`. |
| **Montants `total_amount > 500 $`** | — | `90` (`is_extreme_amount`) | `+90` | Règle de neutralisation des montants extrêmes (`> 500 $`). |
| **Total `total_amount_clean IS NULL`** | — | `16 516` | `16 426 + 90` | Union exacte et disjointe (`chevauchement = 0`) de `is_negative_amount` et `is_extreme_amount`. |
| **Distances `trip_distance <= 0`** | `153 865` | `153 865` (`is_invalid_distance`) | `0` | Aucune des 35 lignes exclues n'avait `trip_distance <= 0`. |
| **Distances `trip_distance > 100 mi`** | `173` | `173` (`is_extreme_distance`) | `+173` | Aucune des 35 lignes exclues n'avait `trip_distance > 100`. |
| **Total `trip_distance_clean IS NULL`** | — | `154 038` | `153 865 + 173` | Union exacte et disjointe (`chevauchement = 0`) de `is_invalid_distance` et `is_extreme_distance`. |

---

## 2. Vérification détaillée point par point

### Point 1 — Durées invalides et extrêmes

Dans `scripts/05_clean_yellow_taxi.py`, les durées sont calculées et neutralisées selon :
- `duration_sec_raw = unix_timestamp(tpep_dropoff_datetime) - unix_timestamp(tpep_pickup_datetime)`
- `is_invalid_duration = tpep_dropoff_datetime IS NULL OR duration_sec_raw <= 0`
- `is_extreme_duration = duration_sec_raw > 10800` (3 heures)
- `duration_min_clean = NULL` si `is_invalid_duration OR is_extreme_duration`.

L'inspection directe des **`35` lignes exclues** (hors fenêtre `2026-10-01 00:00:00 <= pickup < 2026-11-01 00:00:00`) explique intégralement les deux écarts :

1. **Écart `53 808` → `53 807` (`-1` ligne)** :
   Une unique ligne exclue (datée du `1er novembre 2026`) présentait `tpep_pickup_datetime == tpep_dropoff_datetime` (`duration_sec = 0`) :

| `VendorID` | `tpep_pickup_datetime` | `tpep_dropoff_datetime` | `duration_sec` | `trip_distance` | `PULocationID` | `DOLocationID` | `total_amount` |
| ---: | :--- | :--- | ---: | ---: | ---: | ---: | ---: |
| `2` | `2026-11-01 00:31:34` | `2026-11-01 00:31:34` | `0` | `11.6` | `249` | `95` | `114.37` |

2. **Écart `912` → `905` (`-7` lignes)** :
   Sept lignes exclues (toutes entre le `1er` et le `3 novembre 2026`, `VendorID = 2`) présentaient une durée supérieure à `10 800 s` :

| `VendorID` | `tpep_pickup_datetime` | `tpep_dropoff_datetime` | `duration_sec` | `trip_distance` | `PULocationID` | `DOLocationID` | `total_amount` |
| ---: | :--- | :--- | ---: | ---: | ---: | ---: | ---: |
| `2` | `2026-11-01 00:42:36` | `2026-11-01 07:05:15` | `22 959` | `2.22` | `142` | `137` | `27.35` |
| `2` | `2026-11-01 06:03:35` | `2026-11-01 13:21:45` | `26 290` | `2.53` | `211` | `164` | `23.45` |
| `2` | `2026-11-01 06:26:50` | `2026-11-01 13:51:28` | `26 678` | `1.78` | `107` | `68` | `34.14` |
| `2` | `2026-11-02 08:04:00` | `2026-11-02 15:16:42` | `25 962` | `1.83` | `13` | `211` | `25.94` |
| `2` | `2026-11-02 13:35:22` | `2026-11-03 13:21:45` | `85 583` | `6.38` | `68` | `80` | `60.78` |
| `2` | `2026-11-02 14:49:10` | `2026-11-02 22:06:06` | `26 216` | `3.27` | `114` | `256` | `30.78` |
| `2` | `2026-11-03 21:55:06` | `2026-11-04 13:21:45` | `55 599` | `1.21` | `79` | `144` | `15.75` |

Dans `yellow_taxi_clean.parquet`, `duration_sec_raw < 0` vaut `0`, `duration_sec_raw == 0` vaut `53 807`, `is_extreme_duration` vaut `905`, leur intersection vaut `0` et `duration_min_clean IS NULL` vaut exactement `53 807 + 905 = 54 712`.

---

### Point 2 — Montants (`16 426` négatifs vs `16 516` `NULL` dans `total_amount_clean`)

Dans `yellow_taxi_clean.parquet`, la règle de neutralisation est :
`total_amount_clean = NULL` lorsque `total_amount IS NULL OR is_negative_amount OR is_extreme_amount`, où :
- `is_negative_amount` (`total_amount < 0`) = **`16 426`** lignes (`0` dans les 35 exclues).
- `is_extreme_amount` (`total_amount > 500.0`) = **`90`** lignes (`0` dans les 35 exclues).
- `total_amount IS NULL` = **`0`** ligne ; chevauchement entre `< 0` et `> 500` = **`0`**.

Les **`90` valeurs `NULL` supplémentaires** (`16 516 - 16 426 = 90`) correspondent **exactement aux `90` trajets ayant `total_amount > 500 $`** (exemples observés dans `yellow_taxi_clean.parquet` : `8 904.84 $`, `5 000.00 $`, `1 801.00 $`, `1 453.06 $`).  
*(À noter également : `total_amount == 0` concerne `476` lignes qui conservent `0.0` dans `total_amount_clean`, et `fare_amount_clean` compte `16 539` `NULL` en raison de la condition additionnelle `fare_amount < 0`.)*

---

### Point 3 — Distances (`153 865` nulles/<=0 vs `154 038` `NULL` dans `trip_distance_clean`)

Dans `yellow_taxi_clean.parquet`, la règle de neutralisation est :
`trip_distance_clean = NULL` lorsque `is_invalid_distance OR is_extreme_distance`, où :
- `is_invalid_distance` (`trip_distance IS NULL OR trip_distance <= 0`) = **`153 865`** lignes (`0` `NULL`, `0` `< 0`, `153 865` exactement `== 0`, et `0` parmi les 35 lignes exclues).
- `is_extreme_distance` (`trip_distance > 100.0`) = **`173`** lignes (`0` parmi les 35 lignes exclues).
- Chevauchement entre `<= 0` et `> 100` = **`0`**.

La somme exacte des deux ensembles disjoints est **`153 865 + 173 = 154 038`**, ce qui correspond **à l'unité près** aux **`154 038` valeurs `NULL`** observées dans `trip_distance_clean`.

---

## 3. Verdict final

**COHÉRENT — Aucune correction nécessaire.**

Tous les chiffres entre le diagnostic initial (`3A`) et le dataset nettoyé `yellow_taxi_clean.parquet` (`3B`) concordent **mathématiquement à l'unité près** :
- Les écarts sur les durées (`-1` pour `<= 0 s` et `-7` pour `> 3 h`) s'expliquent intégralement par le retrait légitime des `35` trajets hors octobre 2026.
- Les écarts entre les drapeaux bruts et les colonnes `*_clean` (`+90` pour `total_amount_clean`, `+173` pour `trip_distance_clean`, `+905` pour `duration_min_clean`) proviennent exactement des règles de neutralisation des valeurs extrêmes (`> 500 $`, `> 100 miles`, `> 3 heures`).

Le pipeline de l'étape 3B est donc **validé sans réserve** et prêt pour l'étape 4.
