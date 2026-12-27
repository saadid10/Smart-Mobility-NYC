# Étape 4 — Rapport d'Analytique Distribuée (Spark RDD & Spark SQL)

> **RAPPORT DE JALON — étape 4.** Le MLlib annoncé en prochaine étape est réalisé et corrigé ; GraphX reste non commencé. Temps et résultats historiques conservés. Voir la [consolidation](consolidation_step5.md).

**Projet :** Smart Mobility – Urban Taxi Demand Intelligence Platform  
**Date :** 13 décembre 2026  
**Scripts exécutés séquentiellement :** `scripts/08_rdd_analysis.py`, puis `scripts/09_spark_sql_analysis.py`  
**Environnement :** Windows 11, Python `3.11.9`, Java `17.0.12`, PySpark `4.2.1` (`local[*]`, `spark.driver.memory=2g`, `spark.sql.shuffle.partitions=8`).

> **Intégrité et périmètre :** Aucun fichier de `data/raw/` ou `data/processed/` n'a été modifié. Conformément aux règles validées, tous les indicateurs de demande géographique NYC portent **exclusivement sur les trajets avec `is_valid_nyc_pu = TRUE`** (`4 359 650` pickups), en excluant les zones spéciales `264` et `265` des indicateurs de demande géographique et en utilisant les colonnes analytiques nettoyées (`*_clean`).

---

## 1. Partie A — Analytique distribuée avec Spark RDD (`08_rdd_analysis.py`)

### Opérations RDD réalisées et rôle pédagogique/technique

| Opération Spark RDD | Utilisation concrète dans `08_rdd_analysis.py` | Utilité |
| :--- | :--- | :--- |
| **`df_proj.rdd`** | Conversion d'une projection de 5 colonnes (`PULocationID`, `PU_Borough`, `PU_Zone`, `pickup_hour_of_day`, `is_valid_nyc_pu`) en RDD de `Row`. | Évite de sérialiser les 46 colonnes vers les workers Python sur une machine de 8 Go de RAM. |
| **`take(5)`** | Prévisualisation de 5 éléments sur `df_proj.limit(20).rdd.take(5)`, et extraction des 10 premières zones après tri (`take(10)`). | Inspecte un échantillon borné sans jamais rapatrier le dataset en mémoire driver. |
| **`filter()`** | `trips_rdd.filter(lambda row: bool(row["is_valid_nyc_pu"]))`. | Isole les `4 359 650` pickups géographiques NYC en excluant les `6 409` départs en zones `264`/`265`. |
| **`count()`** | Comptage distribué avant et après `filter()`. | Vérifie les volumes exacts (`4 366 059` → `4 359 650`). |
| **`map()` + `reduceByKey(add)`** | Agrégation par `(Borough, 1)`, `(heure, 1)` et `((PULocationID, Borough, Zone), 1)`. | Réduit localement dans chaque partition (combineur côté map) avant le shuffle, contrairement à `groupByKey`. |
| **`sortBy()` / `sortByKey()`** | Tri décroissant par volume (Boroughs, Top 10 zones) ou croissant par clé (`0..23h`). | Classe les clés déjà réduites (≤ 258 clés) à coût négligeable. |

### Temps d'exécution mesurés (script `08_rdd_analysis.py`)

- Initialisation lecture Parquet + création RDD : **`3.47 s`**
- `trips_rdd.count()` (`4 366 059` lignes) : **`12.08 s`**
- `filter(is_valid_nyc_pu).count()` (`4 359 650` lignes) : **`11.04 s`**
- Pickups par Borough (`map + reduceByKey + sortBy`) : **`25.75 s`**
- Pickups par heure (`map + reduceByKey + sortByKey`) : **`25.50 s`**
- Top 10 zones (`map + reduceByKey + sortBy + take(10)`) : **`23.09 s`**
- Validation croisée avec `hourly_demand.parquet` : **`1.95 s`**
- **Durée totale du script 08 :** **`120.46 s`**

*(Note : les opérations RDD Python sont plus lentes que DataFrames/SQL en raison de la sérialisation JVM ↔ Python pour chaque ligne, ce qui illustre concrètement l'intérêt du moteur Catalyst/Tungsten des DataFrames et de Spark SQL.)*

---

## 2. Partie B — Analytique avec Spark SQL (`09_spark_sql_analysis.py`)

Deux vues temporaires ont été enregistrées sans `cache()` massif en RAM :
- `trips_clean` ← `data/processed/yellow_taxi_clean.parquet`
- `hourly_demand` ← `data/processed/hourly_demand.parquet`

### Requêtes SQL exécutées et temps d'exécution

| Requête | Objectif analytique | Temps requête |
| :--- | :--- | ---: |
| **Q0** | Contrôle global : `COUNT(*)` total, `is_valid_nyc_pu = TRUE/FALSE` vs `SUM(pickup_count)` | `4.72 s` |
| **Q1** | Demande, zones actives, valeurs valides (`COUNT(col_clean)`), montants négatifs et revenus positifs par **Borough** | `3.69 s` |
| **Q2** | Profil horaire complet (`0h` à `23h`) : volumes, part `%` et moyennes nettoyées | `1.08 s` |
| **Q3 / Q3b** | Demande par **jour de la semaine** (avec moyenne par occurrence calendaire en oct. 2026) et **semaine vs week-end** | `1.67 s` / `0.84 s` |
| **Q4** | **Top 10 des zones de pickup** (`PULocationID`, `Borough`, `Zone`, revenu nettoyé) | `1.49 s` |
| **Q5a / Q5b / Q5c** | Flux **Pickup → Dropoff** : Top 15 corridors intra-NYC, matrice inter-boroughs, et Top 10 flux sortants vers `265` | `2.25 s` / `1.27 s` / `0.94 s` |
| **Q6** | Statistiques descriptives (`MIN`, `P25`, `Médiane`, `P75`, `P95`, `MAX`, `AVG`, `STDDEV`) sur `*_clean` | `34.60 s` |
| **Q6b** | Ventilation `is_ehail` × `is_negative_amount` (séparation stricte des montants négatifs) | `1.01 s` |

- **Somme des temps de calcul SQL (`Q0`–`Q6b`) :** **`53.56 s`**
- **Durée totale du script 09 (incluant l'affichage formaté `createDataFrame(rows).show()` des 11 tableaux) :** **`311.32 s`**

---

## 3. Principaux résultats analytiques observés

### A. Demande par Borough (`is_valid_nyc_pu = TRUE` — Total = `4 359 650`)

| Borough | Pickups | Part (%) | Zones actives | Valides dist. | Dist. moy. (mi) | Durée moy. (min) | Valides montant | Montants négatifs | Montant moy. clean ($) | Revenu positif clean ($) |
| :--- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| **Manhattan** | `3 824 063` | `87.71 %` | `66` | `3 694 718` | `2.79` | `16.89` | `3 811 091` | `12 950` | `28.09` | `107 055 489.44` |
| **Queens** | `362 524` | `8.32 %` | `69` | `351 106` | `11.42` | `36.20` | `359 293` | `3 183` | `70.26` | `25 243 919.98` |
| **Brooklyn** | `148 116` | `3.40 %` | `61` | `139 008` | `5.90` | `26.07` | `147 931` | `178` | `41.81` | `6 184 480.19` |
| **Bronx** | `23 861` | `0.55 %` | `42` | `21 979` | `7.62` | `26.07` | `23 829` | `32` | `41.30` | `984 069.63` |
| **Staten Island** | `596` | `0.01 %` | `19` | `552` | `10.23` | `28.32` | `592` | `4` | `55.93` | `33 109.20` |
| **EWR** | `490` | `0.01 %` | `1` | `125` | `1.77` | `1.33` | `485` | `5` | `118.94` | `57 684.35` |

- **Concentration géographique :** Manhattan concentre **`87,71 %`** des départs, suivi de Queens (**`8,32 %`**, principalement porté par JFK et LaGuardia avec les trajets les plus longs et coûteux : `11,42 mi`, `70,26 $` en moyenne).

### B. Profil horaire (`0h` à `23h`)
- **Creux nocturne :** **`04h`** (`36 551` départs, soit `0,84 %`) et **`05h`** (`38 799`, soit `0,89 %`), caractérisés par la distance moyenne la plus élevée (`5,72`–`6,15 mi`, départs aéroports/banlieue tôt le matin).
- **Pic principal :** **`18h`** (**`307 005`** départs, **`7,04 %`** du volume mensuel), encadré par **`17h`** (`284 457`, `6,52 %`) et **`19h`** (`284 382`, `6,52 %`), avec un second palier en soirée à **`21h`** (`273 361`, `6,27 %`).
- **Congestion maximale l'après-midi :** la durée moyenne culmine entre **`14h`** et **`16h`** (`21,49` à **`21,73 min`**).

### C. Demande par jour de la semaine & Semaine vs Week-end
En octobre 2026 (31 jours : `22` jours de semaine, `9` jours de week-end avec 5 jeudis/vendredis/samedis) :
- **Semaine (Lun–Ven, 22 j) :** `3 020 018` départs (`69,27 %`), soit **`137 274` départs/jour**.
- **Week-end (Sam–Dim, 9 j) :** `1 339 632` départs (`30,73 %`), soit **`148 848` départs/jour** (`+8,4 %` par jour par rapport à la semaine !).
- **Jour le plus actif en moyenne journalière :** **Samedi** (`158 682` départs/jour, `793 410` sur 5 samedis), suivi de **Vendredi** (`150 494`/jour) et **Jeudi** (`148 990`/jour). **Lundi** est le plus calme (`111 973`/jour, incluant Columbus Day le 12 octobre).

### D. Top 10 des zones de pickup (`is_valid_nyc_pu = TRUE`)

| Rang | `PULocationID` | Borough | Zone | Pickups | Part NYC | Dist. moy. (mi) | Durée moy. (min) | Montant moy. clean ($) |
| ---: | ---: | :--- | :--- | ---: | ---: | ---: | ---: | ---: |
| 1 | `237` | Manhattan | Upper East Side South | `203 040` | `4.66 %` | `1.92` | `13.76` | `23.19` |
| 2 | `236` | Manhattan | Upper East Side North | `181 328` | `4.16 %` | `2.14` | `14.47` | `24.02` |
| 3 | `161` | Manhattan | Midtown Center | `172 034` | `3.95 %` | `2.52` | `17.18` | `29.08` |
| 4 | `132` | Queens | JFK Airport | `152 277` | `3.49 %` | `15.62` | `44.10` | `83.15` |
| 5 | `142` | Manhattan | Lincoln Square East | `135 645` | `3.11 %` | `2.41` | `14.91` | `25.25` |
| 6 | `162` | Manhattan | Midtown East | `128 046` | `2.94 %` | `2.48` | `16.54` | `27.87` |
| 7 | `79` | Manhattan | East Village | `122 100` | `2.80 %` | `2.95` | `16.79` | `28.48` |
| 8 | `186` | Manhattan | Penn Station/Madison Sq West | `121 572` | `2.79 %` | `2.47` | `18.55` | `28.84` |
| 9 | `138` | Queens | LaGuardia Airport | `116 479` | `2.67 %` | `9.66` | `35.54` | `72.56` |
| 10 | `230` | Manhattan | Times Sq/Theatre District | `115 949` | `2.66 %` | `3.24` | `18.60` | `32.57` |

### E. Flux Pickup → Dropoff
- **Corridors intra-NYC (`is_valid_nyc_pu = TRUE AND is_special_do_zone = FALSE`) :**
  - Le premier corridor est **`237 → 236`** (Upper East Side South → North : **`29 766`** trajets, `1.02 mi`, `7.82 min`, `16.22 $`), suivi du sens inverse **`236 → 237`** (**`25 542`** trajets) et des flux intra-zone **`237 → 237`** (`19 584`) et **`236 → 236`** (`18 032`).
- **Matrice inter-boroughs :** **`Manhattan → Manhattan`** représente **`80,10 %`** des flux géographiques (`3 474 277` trajets), suivi de **`Queens → Manhattan`** (`212 173`, `4,89 %`, `12,43 mi`, `78,01 $`), **`Manhattan → Brooklyn`** (`156 524`, `3,61 %`) et **`Manhattan → Queens`** (`140 816`, `3,25 %`).
- **Flux sortants vers la zone spéciale `265` (`Outside of NYC`) :** dominés par **`JFK Airport (132) → 265`** (**`6 520`** trajets, `20,43 mi`, `125,91 $`) et **`LaGuardia (138) → 265`** (**`1 799`** trajets, `21,50 mi`, `147,01 $`).

### F. Indicateurs descriptifs sur colonnes analytiques nettoyées (`is_valid_nyc_pu = TRUE`)

| Métrique nettoyée | Total trajets NYC | Valeurs valides | Valeurs neutralisées | `Min` | `P25` | `Médiane` | `P75` | `P95` | `Max` | `Moyenne` | `Écart-type` |
| :--- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| **`trip_distance_clean` (mi)** | `4 359 650` | `4 207 488` | `152 162` | `0.01` | `1.14` | `2.04` | `4.30` | `12.43` | `99.96` | **`3.64`** | `4.27` |
| **`duration_min_clean` (min)** | `4 359 650` | `4 304 991` | `54 659` | `0.02` | `9.62` | `15.80` | `24.52` | `44.30` | `179.93` | **`18.87`** | `13.28` |
| **`total_amount_clean` ($)** | `4 359 650` | `4 343 221` | `16 429` | `0.00` | `18.48` | `25.44` | `37.48` | `80.49` | `500.00` | **`32.13`** | `21.97` |
| **`fare_amount_clean` ($)** | `4 359 650` | `4 343 198` | `16 452` | `0.00` | `10.70` | `17.70` | `29.19` | `61.80` | `499.00` | **`23.01`** | `18.08` |

- **Ventilation E-hail & montants négatifs (Q6b) :**
  - Courses compteur positives/nulles (`is_ehail=false, is_negative_amount=false`) : `3 019 130` (`69,25 %`), moyenne `30,29 $`.
  - Courses e-hail positives/nulles (`is_ehail=true, is_negative_amount=false`) : `1 324 168` (`30,37 %`), moyenne `36,33 $` (`4,52 mi` contre `3,28 mi` au compteur).
  - Montants négatifs (`is_negative_amount=true`, non assimilés à des revenus) : `16 318` compteur (`-470 925,57 $` bruts) + `34` e-hail (`-1 074,31 $` bruts) = **`16 352`** sur les zones géographiques NYC (`74` autres étant sur `PU IN (264, 265)`).

---

## 4. Validations croisées obligatoires (`RDD ↔ Spark SQL ↔ hourly_demand`)

| Contrôle de cohérence | RDD (`08`) | Spark SQL (`09`) | `hourly_demand.parquet` | Statut |
| :--- | ---: | ---: | ---: | :---: |
| **Total pickups géographiques NYC (`is_valid_nyc_pu = TRUE`)** | `4 359 650` | `4 359 650` | `4 359 650` | **CONCORDANCE EXACTE** |
| **Manhattan** | `3 824 063` | `3 824 063` | `3 824 063` | **CONCORDANCE EXACTE** |
| **Queens** | `362 524` | `362 524` | `362 524` | **CONCORDANCE EXACTE** |
| **Brooklyn** | `148 116` | `148 116` | `148 116` | **CONCORDANCE EXACTE** |
| **Bronx** | `23 861` | `23 861` | `23 861` | **CONCORDANCE EXACTE** |
| **Staten Island** | `596` | `596` | `596` | **CONCORDANCE EXACTE** |
| **EWR** | `490` | `490` | `490` | **CONCORDANCE EXACTE** |
| **Somme des 24 heures (`00h..23h`)** | `4 359 650` | `4 359 650` | `4 359 650` | **CONCORDANCE EXACTE** |
| **Top 10 zones (IDs et volumes)** | `237: 203 040`, ..., `230: 115 949` | `237: 203 040`, ..., `230: 115 949` | Identique | **CONCORDANCE EXACTE** |

---

## 5. Difficultés rencontrées et solutions apportées

1. **Crash `Python worker exited unexpectedly (Connection reset by peer)` lors de `trips_rdd.take(5)` sous Windows + Spark 4.2.1 (`08_rdd_analysis.py`)** :
   - *Cause identifiée par diagnostic :* sous Windows, lorsqu'on appelle `.take(5)` directement sur un RDD issu d'une grande partition Parquet (> 1 M lignes), le worker Python consomme 5 lignes puis ferme son flux d'entrée, provoquant un `IOException: Connection reset by peer` côté JVM (`ReaderInputStream.writeBufferedInputToPythonWorker`). De plus, pointer `PYSPARK_PYTHON` vers le dossier protégé `C:\Program Files\WindowsApps\...` génère `CreateProcess error=5, Access is denied`.
   - *Solution appliquée :* utiliser `sys.executable` (alias `WindowsApps` local) pour `PYSPARK_PYTHON`/`PYSPARK_DRIVER_PYTHON` et borner la prévisualisation par `df_proj.limit(20).rdd.take(5)` (tandis que `.take(10)` sur les clés déjà agrégées par `reduceByKey` s'exécute sans erreur).
2. **Surcharge de formatage dans `09_spark_sql_analysis.py` (`311.32 s` au total vs `53.56 s` de requêtes SQL)** :
   - *Observation :* les 11 requêtes SQL n'ont pris que `53.56 s` au total, le reste du temps étant dû à la recréation de petits DataFrames Python (`spark.createDataFrame(rows).show()`) pour l'affichage console et aux fenêtres `SUM(...) OVER ()` sans partitionnement (`WindowExec`).
   - *Recommandation ultérieure :* formater les petits résultats agrégés directement en Python lors de l'affichage plutôt que de re-sérialiser vers Spark.

---

## 6. Conclusion

L'étape 4 (RDD et Spark SQL) est **entièrement validée** : toutes les métriques concordent à l'unité près (`4 359 650` pickups NYC) entre les pipelines RDD, Spark SQL et `hourly_demand.parquet`, sous 8 Go de RAM et sans aucune modification des données sources ou préparées. Le projet est prêt pour l'**Étape 5 (GraphX avec Scala et/ou MLlib)**.
