# Audit Technique Complet — Smart Mobility : Urban Taxi Demand Intelligence Platform

> **AUDIT HISTORIQUE — avant nettoyage.** Cet instantané décrit les étapes 1–2 seulement. Les mentions « non commencé », « processed vide » et les 22 % sont dépassés : les étapes 1–5 sont réalisées. Contenu initial conservé. État courant : [consolidation](consolidation_step5.md).

**Date de l'audit :** 13 décembre 2026  
**Auditeur :** Senior Big Data Engineer & Technical Auditor  
**Périmètre :** État réel du dépôt `ProjetSparkIADATA`, des données, de l'environnement Windows local (8 Go RAM) et de la couverture des exigences du module Big Data (5e année Data & IA – EMSI Marrakech).  
**Mode d'intervention :** Lecture seule (*Read-Only*), aucune modification de code source ou de données brutes.

---

## 1. Résumé exécutif

À la date du 13 décembre 2026, le projet repose sur des **fondations d'ingestion et d'exploration propres, reproductibles et techniquement vérifiées**, mais l'ensemble de la chaîne de valeur analytique, prédictive, streaming, graphe et visuelle reste encore à développer.

- **Ce qui est réellement achevé :** L'acquisition des trois datasets officiels NYC TLC (octobre 2026) dans `data/raw/` et leur exploration diagnostique complète (`scripts/01` à `04`, documentée dans `docs/data_exploration_report.md`).
- **Ce qui n'est pas commencé :** Tout le pipeline de nettoyage et de transformation vers `data/processed/`, l'exploitation des RDD, les requêtes Spark SQL, le modèle MLlib de prédiction de la demande, la simulation Structured Streaming, l'analyse de graphe GraphX (Scala) et le dashboard Streamlit.
- **Avancement global réel estimé : ~22 %** (calcul détaillé en section 8).
- **Verdict technique :** L'environnement Python/Java/PySpark/GeoPandas/Hadoop (`winutils.exe`) est opérationnel localement, mais plusieurs points critiques doivent être traités avant et pendant la reprise du développement (règles de nettoyage des dates/anomalies non encore tranchées, absence de compilateur Scala/sbt autonome pour GraphX, risques liés aux workers Python RDD sous Windows Store Python et contrainte stricte des 8 Go de RAM).

---

## 2. État réel du projet

L'inspection directe du système de fichiers montre qu'aucun développement n'a été ajouté depuis le 9 décembre 2026 (`LastWriteTime` de l'ensemble des fichiers au `12/9/2026`) :

- **`data/raw/`** contient les 3 datasets bruts officiels intacts.
- **`data/processed/`** est **entièrement vide** (aucun fichier Parquet nettoyé, enrichi ou agrégé généré).
- **`notebooks/`** est **entièrement vide**.
- **`scripts/`** contient uniquement le script d'acquisition (`download_data.py`) et les 4 scripts d'exploration (`01_` à `04_`). Aucun script `05_clean_yellow_taxi.py`, `06_prepare_taxi_zones.py`, `07_build_hourly_demand.py`, script MLlib, streaming, Scala/GraphX ou Streamlit n'existe.
- **`docs/`** contient uniquement `data_exploration_report.md` (avant l'ajout du présent audit).
- **Dashboard & logs :** aucun fichier d'application Streamlit ni dossier de logs d'exécution n'est présent dans le dépôt.

---

## 3. Arborescence et fichiers importants

### Arborescence réelle observée

```text
ProjetSparkIADATA/
├── data/
│   ├── raw/
│   │   ├── yellow_taxi/
│   │   │   └── yellow_tripdata_2026-10.parquet        (75 037 842 octets)
│   │   ├── taxi_zone_lookup/
│   │   │   └── taxi_zone_lookup.csv                   (12 331 octets)
│   │   └── taxi_zone_shapefile/
│   │       ├── taxi_zones.zip                         (1 022 574 octets)
│   │       └── taxi_zones/
│   │           ├── taxi_zones.shp                     (1 586 264 octets)
│   │           ├── taxi_zones.dbf                     (59 927 octets)
│   │           ├── taxi_zones.shx                     (2 204 octets)
│   │           ├── taxi_zones.prj                     (565 octets)
│   │           └── taxi_zones.cpg                     (5 octets)
│   ├── processed/                                     (VIDE)
│   └── README.md                                      (4 022 octets)
├── docs/
│   ├── data_exploration_report.md                     (10 089 octets)
│   └── audit_avancement_2026-12-13.md                 (présent rapport)
├── notebooks/                                         (VIDE)
├── scripts/
│   ├── download_data.py                               (15 902 octets)
│   ├── 01_explore_yellow_taxi.py                      (6 830 octets)
│   ├── 02_explore_zone_lookup.py                      (5 197 octets)
│   ├── 03_explore_zone_shapefile.py                   (4 901 octets)
│   └── 04_check_datasets_consistency.py               (8 630 octets)
├── README.md                                          (2 506 octets)
└── requirements.txt                                   (116 octets)
```

### Rôle des dossiers et fichiers clés

- **`data/raw/`** : Zone de stockage brute en lecture seule des données officielles NYC TLC.
- **`data/processed/`** : Espace prévu pour les tables nettoyées, les référentiels géographiques préparés (`EPSG:4326`), les matrices OD et les agrégats horaires prêts pour MLlib, GraphX et Streamlit. Actuellement vide.
- **`scripts/`** : Contient les pipelines Python/PySpark exécutables depuis la racine du projet.
- **`docs/`** : Documentation technique et rapports d'analyse du projet.
- **`notebooks/`** : Espace prévu pour le prototypage ou les démonstrations (non utilisé à ce jour).
- **`requirements.txt`** : Liste partielle des dépendances (`pyspark>=4.0.0`, `pyarrow>=18.0.0`, `requests>=2.31.0`, `beautifulsoup4>=4.12.0`, `tqdm>=4.66.0`, `pandas>=2.2.0`, `geopandas>=1.0.0`). Manquent notamment `streamlit`, `plotly` et `scikit-learn` (bien que présents dans l'environnement Python local).
- **`README.md`** : Présentation générale du projet, **non mise à jour depuis l'étape 1** (l'arborescence affichée ne mentionne encore que `download_data.py`).

---

## 4. Audit des datasets

Une vérification directe et non destructive des métadonnées sur disque confirme l'intégrité des trois sources brutes :

1. **Yellow Taxi Trip Records (`data/raw/yellow_taxi/yellow_tripdata_2026-10.parquet`)**
   - Vérification PyArrow : `4 366 094` lignes, `21` colonnes, `5` row groups (`75 037 842` octets).
   - Colonnes récentes présentes : `cbd_congestion_fee` (`double`) et `request_source` (`string`).
2. **Taxi Zone Lookup (`data/raw/taxi_zone_lookup/taxi_zone_lookup.csv`)**
   - Vérification disque : `266` lignes (en-tête + `265` zones), `4` colonnes (`LocationID`, `Borough`, `Zone`, `service_zone`), plage continue `1..265`.
3. **Taxi Zone Shapefile (`data/raw/taxi_zone_shapefile/taxi_zones/taxi_zones.shp`)**
   - Vérification GeoPandas : `263` géométries (`240` `Polygon`, `23` `MultiPolygon`), CRS `EPSG:2263` (`NAD83 / New York Long Island (ftUS)`), `0` géométrie invalide, `0` doublon sur `LocationID`.

### Suivi des anomalies précédemment signalées

Toutes les anomalies majeures ont bien été **documentées** dans `docs/data_exploration_report.md`, mais **aucune n'a encore été corrigée ni tranchée par une règle métier implémentée dans le code** :

| Anomalie détectée | État dans le rapport d'exploration | État dans le code / prise de décision |
| :--- | :--- | :--- |
| Dates `tpep_pickup_datetime` de `2009-01-01` à `2026-11-06` dans le fichier `2026-10` | Documentée (section 4 et 8.1) | **Non investiguée quantitativement, non filtrée.** Aucun comptage du nombre exact de lignes hors octobre 2026 n'a encore été réalisé. |
| Horodatages `pickup == dropoff` (observé notamment pour `VendorID = 7`) | Documentée (section 8.2) | **Non quantifiée, non corrigée.** Aucun calcul de durée de trajet ni seuil de filtrage défini. |
| Valeurs nulles corrélées (`1 324 730` lignes soit `30,34 %` sur 5 colonnes ; `69,67 %` sur `request_source`) | Documentée (section 3 et 8.3) | **Aucune stratégie définie** (imputation, conservation ou filtrage selon usage ML/analytique). |
| Valeurs négatives (`fare_amount` min `-820.0`, `total_amount` min `-828.0`) et extrêmes (`trip_distance` max `234 596.86`) | Documentée (section 4 et 8.4) | **Non quantifiées, non nettoyées** (aucun comptage des lignes négatives/nulles/aberrantes). |
| Zones spéciales `264` (`Unknown`) et `265` (`Outside of NYC`) sans géométrie Shapefile | Documentée et quantifiée (`PU=4 408 / DO=4 979` et `PU=2 002 / DO=20 781`) | **Aucune décision actée** : faut-il les exclure du ML et de la carte tout en les comptabilisant dans les indicateurs globaux ? |
| CRS `EPSG:2263` (US survey foot) du Shapefile | Documentée (section 6 et 8.5) | **Non reprojeté.** Aucun export GeoJSON/Parquet en `EPSG:4326` (WGS84) pour Streamlit/Plotly/Folium. |

---

## 5. Audit des scripts

### Scripts existants (Étape 1 & Étape 2)

1. **`scripts/download_data.py` (452 lignes)** — **Conforme et robuste.**
   - Découverte dynamique des liens officiels sur le portail TLC, requête `HEAD` avec `Accept-Encoding: identity`, téléchargement streaming par blocs de `256 KiB` via fichier `.part`, idempotence, extraction ZIP sécurisée (anti Zip-Slip) et validation sans chargement complet en RAM.
2. **`scripts/01_explore_yellow_taxi.py` (189 lignes)** — **Correct et adapté à 8 Go RAM.**
   - SparkSession `local[*]`, `driver.memory = 2g`, `shuffle.partitions = 8`. Schéma, 10 premières lignes, comptes globaux, agrégation des nuls en une passe, `summary()`, bornes `tpep_pickup_datetime`, distincts PU/DO.
   - *Limites constatées :* ne mesure pas la durée des trajets (`dropoff - pickup`), ne compte pas le nombre de lignes hors `2026-10`, négatives ou aberrantes, et ne vérifie pas `tpep_dropoff_datetime` min/max.
3. **`scripts/02_explore_zone_lookup.py` (142 lignes)** — **Correct.**
   - Lecture CSV PySpark, détection insensible à la casse (`LocationID`, `Borough`, `Zone`), vérification des doublons et des trous dans la séquence `1..265`.
4. **`scripts/03_explore_zone_shapefile.py` (124 lignes)** — **Correct.**
   - Lecture GeoPandas, inspection CRS, validité géométrique (`is_valid`, `isna`, `is_empty`), contrôle d'unicité de `LocationID`, emprise et surfaces.
5. **`scripts/04_check_datasets_consistency.py` (212 lignes)** — **Correct.**
   - Agrège côté Spark les volumes PU/DO (~260 lignes seulement ramenées au driver), croise Taxi, Lookup et Shapefile, et isole les `5` zones non utilisées (`103, 104, 105, 110, 199`), les `2` zones spéciales (`264, 265`) et les `258` zones communes.
   - *Point mineur :* ne compare pas d'éventuelles divergences orthographiques entre `Borough`/`Zone` du Lookup et `borough`/`zone` du Shapefile.

### Scripts absents (Étapes 3 et suivantes)

- `scripts/05_clean_yellow_taxi.py` : **ABSENT**
- `scripts/06_prepare_taxi_zones.py` : **ABSENT**
- `scripts/07_build_hourly_demand.py` : **ABSENT**
- Tout script RDD, Spark SQL, MLlib, Structured Streaming, GraphX (Scala) ou application Streamlit : **ABSENT**

---

## 6. Audit de chaque technologie Big Data

### A. Parquet
- **Statut :** **EN COURS** (lecture brute uniquement).
- **Fichiers :** `scripts/download_data.py` (vérification PyArrow), `scripts/01_explore_yellow_taxi.py`, `scripts/04_check_datasets_consistency.py`.
- **Réalisation concrète :** Lecture du fichier mensuel brut `yellow_tripdata_2026-10.parquet` avec projection colonnaire implicite de Spark/Parquet.
- **Validité :** Correcte en lecture, mais aucun fichier Parquet transformé, nettoyé ou partitionné (ex. par jour/zone) n'a été écrit dans `data/processed/`.
- **Reste à faire :** Écrire les datasets nettoyés, les agrégats horaires et les matrices OD au format Parquet compressé (Snappy) dans `data/processed/`, avec partitionnement réfléchi (sans générer des milliers de petits fichiers sur Windows).

### B. RDD
- **Statut :** **NON COMMENCÉ**.
- **Fichiers :** Aucun (`0` occurrence de `.rdd`, `map`, `filter`, `flatMap`, `reduceByKey` dans `scripts/`).
- **Reste à faire :** Implémenter un module pédagogique RDD dédié (ex. calcul distribué de métriques sur un sous-ensemble ou sur le mois nettoyé via `map`, `filter`, `flatMap`, `reduceByKey`, `countByKey`/`takeOrdered`) en configurant impérativement `PYSPARK_PYTHON` et `PYSPARK_DRIVER_PYTHON` pour éviter les erreurs de workers Python sous Windows.

### C. DataFrames
- **Statut :** **EN COURS** (exploration basique uniquement).
- **Fichiers :** `scripts/01_explore_yellow_taxi.py`, `02_explore_zone_lookup.py`, `04_check_datasets_consistency.py`.
- **Réalisation concrète :** Lecture Parquet/CSV, `printSchema`, `select`, `agg`, `groupBy().count()`, `orderBy`, `limit`.
- **Reste à faire :** Filtrage de nettoyage (dates, durées, distances, montants, zones), création de colonnes dérivées (`pickup_hour`, `day_of_week`, `trip_duration_min`), jointure broadcast avec le Lookup, agrégation de la grille complète `(zone × heure)` incluant les heures à demande nulle (`0` trajet), et écriture dans `data/processed/`.

### D. Spark SQL
- **Statut :** **NON COMMENCÉ**.
- **Fichiers :** Aucun (`0` appel à `createOrReplaceTempView` ou `spark.sql`).
- **Reste à faire :** Enregistrer des vues SQL temporaires sur les trajets nettoyés et la table Lookup, et exécuter des requêtes analytiques Spark SQL (top zones/heures de pointe, profils semaine vs week-end, flux inter-boroughs, revenus moyens, taux de pourboire).

### E. MLlib
- **Statut :** **NON COMMENCÉ**.
- **Fichiers :** Aucun.
- **Reste à faire :**
  1. Construire la série spatio-temporelle complète `(LocationID, hour_ts) -> pickup_count` (y compris les zéros pour les heures sans course dans une zone active).
  2. Construire des features temporelles et autorégressives (`hour`, `day_of_week`, `is_weekend`, lags `t-1h`, `t-2h`, `t-24h`, moyenne glissante `3h`/`24h`, caractéristiques de zone/borough).
  3. Appliquer un **découpage chronologique strict** (ex. jours 1–21 train, 22–26 validation, 27–31 test) — **aucun split aléatoire**, afin d'éviter toute fuite temporelle (*data leakage*).
  4. Entraîner et comparer plusieurs modèles `pyspark.ml` (`LinearRegression`, `RandomForestRegressor`, `GBTRegressor`) via `Pipeline` (`VectorAssembler`, `StringIndexer` / `OneHotEncoder`).
  5. Évaluer avec `RegressionEvaluator` sur **MAE, RMSE et R²**, puis sauvegarder modèle et prédictions.

### F. Structured Streaming
- **Statut :** **NON COMMENCÉ**.
- **Fichiers :** Aucun.
- **Reste à faire :** Implémenter une simulation de flux historique (rejeu micro-batch de fichiers Parquet/JSON découpés par tranches horaires depuis un dossier source `stream_input/` avec `spark.readStream` et `maxFilesPerTrigger=1`), avec fenêtre temporelle / `watermark` ou agrégation par zone et écriture vers un sink mémoire/Parquet pour alimenter ou démontrer le suivi de flux simulé (sans le présenter comme du temps réel GPS).

### G. GraphX
- **Statut :** **NON COMMENCÉ**.
- **Fichiers :** Aucun fichier `.scala`, `build.sbt` ou `pom.xml`.
- **Diagnostic architectural crucial :** PySpark n'expose pas d'API native GraphX. Or l'environnement dispose de `spark-graphx_2.13-4.2.1.jar`, `scala-library-2.13.18.jar`, `spark-shell.CMD` et `spark-submit.CMD` (dans PySpark), mais **aucun compilateur `scala`/`scalac`/`sbt`/`mvn` autonome n'est installé**.
- **Reste à faire :**
  1. Exporter depuis PySpark vers `data/processed/graph/` la table des sommets (`LocationID`, `Zone`, `Borough`) et la table des arêtes orientées pondérées (`src = PULocationID`, `dst = DOLocationID`, `weight = trip_count`).
  2. Exécuter un script Scala GraphX via `spark-shell -i scripts/graphx_analysis.scala` (solution la plus légère sans installer sbt/Maven) pour construire `Graph(vertices, edges)`, calculer `inDegrees`, `outDegrees`, `pageRank` et identifier les pôles d'origine/destination et corridors majeurs.
  3. Exporter les résultats (CSV/Parquet) dans `data/processed/graph/` pour réintégration dans PySpark et le dashboard Streamlit.

### H. Streamlit
- **Statut :** **NON COMMENCÉ**.
- **Fichiers :** Aucun (`app.py` absent).
- **Constat environnement :** `streamlit 1.57.0`, `plotly 6.7.0` et `pydeck 0.9.2` sont déjà installés dans Python, mais absents de `requirements.txt`.
- **Reste à faire :** Développer un dashboard léger connecté exclusivement aux agrégats et prédictions pré-calculés dans `data/processed/` (jamais aux 4,36 M de trajets bruts ni à une SparkSession démarrée dans l'interface web), incluant cartes choroplèthes (`EPSG:4326`), courbes de demande horaire, graphe OD (résultats GraphX) et comparaison réel vs prédit MLlib.

---

## 7. Audit de l'environnement technique

Vérification exécutée le 13 décembre 2026 :

| Composant | État réel | Version / Chemin | Compatibilité Windows / Remarques |
| :--- | :--- | :--- | :--- |
| **OS** | Présent | `Windows-10-10.0.26100-SP0` (Windows 11) | 8 Go RAM, GTX 1050 Ti. |
| **Python** | Présent | `3.11.9` (WindowsApps Store) | Attention : chemin avec alias Microsoft Store (`PYSPARK_PYTHON` non défini). |
| **Java** | Présent | `17.0.12` LTS (`JAVA_HOME = C:\Program Files\Java\jdk-17`) | Compatible avec Spark `4.2.1`. |
| **HADOOP_HOME** | Présent | `C:\hadoop` (`winutils.exe`, `hadoop.dll` présents) | Bon point : évite l'erreur `HADOOP_HOME is unset` lors des écritures Parquet. |
| **PySpark / Spark** | Présent | `4.2.1` (mode local) | Embarque `spark-shell`, `spark-submit`, Scala `2.13.18` et `spark-graphx_2.13-4.2.1.jar`. |
| **Pandas / PyArrow** | Présents | `pandas 2.2.3` / `pyarrow 24.0.0` | OK. |
| **GeoPandas / SIG** | Présents | `geopandas 1.2.1`, `shapely 2.2.0`, `pyogrio 0.13.0`, `pyproj 3.7.2` | OK (`pyogrio` évite les soucis GDAL sous Windows). |
| **Scikit-learn** | Présent | `1.7.2` | Présent localement mais absent de `requirements.txt`. |
| **Streamlit / Plotly / PyDeck** | Présents | `streamlit 1.57.0`, `plotly 6.7.0`, `pydeck 0.9.2` | Présents localement mais absents de `requirements.txt`. `folium` absent. |
| **Scala / sbt / Maven CLI** | **Absents** | Non trouvés sur le `PATH` | Exécution Scala GraphX possible via `spark-shell`, sinon installation `sbt` requise pour compiler un JAR. |

---

## 8. Tableau d'avancement et estimation globale

| Étape | Statut réel | Preuve trouvée | Travail restant |
| :--- | :--- | :--- | :--- |
| **Acquisition des données** | **TERMINÉ** | `scripts/download_data.py`, `data/README.md`, 3 datasets vérifiés dans `data/raw/` | Aucun (sauf si ajout d'un second mois plus tard). |
| **Exploration** | **TERMINÉ** | `scripts/01_` à `04_` exécutés, `docs/data_exploration_report.md` | Quantifier précisément les volumes d'anomalies lors de l'audit de nettoyage. |
| **Nettoyage** | **NON COMMENCÉ** | Aucun script `05_clean_yellow_taxi.py` ; `data/processed/` vide | Investigation fine des anomalies + règles de filtrage + écriture dataset propre. |
| **Préparation des données** | **NON COMMENCÉ** | Aucun script `06_` ou `07_` ; `data/processed/` vide | Jointure Lookup, reprojection `EPSG:4326`, grille `(zone × heure)` avec zéros, matrice OD. |
| **Parquet** | **EN COURS** | Lecture du Parquet brut validée dans `01_` et `04_` | Écriture Parquet structurée/compressée des sorties nettoyées et agrégées dans `data/processed/`. |
| **RDD** | **NON COMMENCÉ** | Aucun appel `.rdd`, `map`, `filter`, `flatMap`, `reduceByKey` | Développer et exécuter un traitement distribué RDD dédié. |
| **DataFrames** | **EN COURS** | Lectures, `agg`, `groupBy` dans `01_`, `02_`, `04_` | Transformations métier, jointures, fenêtres temporelles, feature engineering. |
| **Spark SQL** | **NON COMMENCÉ** | Aucun `createOrReplaceTempView` ni `spark.sql()` | Requêtes SQL analytiques documentées sur les données préparées. |
| **MLlib** | **NON COMMENCÉ** | Aucun script ou pipeline `pyspark.ml` | Features lag, split chronologique, entraînement modèles, évaluation MAE/RMSE/R². |
| **Structured Streaming** | **NON COMMENCÉ** | Aucun `readStream` / `writeStream` | Simulation micro-batch de flux historique et agrégation fenêtrée. |
| **GraphX** | **NON COMMENCÉ** | Aucun script Scala (`spark-graphx_2.13-4.2.1.jar` présent dans Spark) | Export sommets/arêtes depuis PySpark + script Scala GraphX (`spark-shell`) + export métriques. |
| **Dashboard** | **NON COMMENCÉ** | Aucun fichier Streamlit (`requirements.txt` incomplet) | Interface Streamlit connectée à `data/processed/` (cartes, séries, graphe, prédictions). |

### Calcul de l'estimation globale d'avancement : **~22 %**

Plutôt que de compter le nombre de fichiers créés, l'estimation est calculée sur les 12 composantes du cahier des charges en attribuant `100 %` à **TERMINÉ**, `30 %` à **EN COURS** (moyenne de `35 %` Parquet et `25 %` DataFrames, limités à la seule lecture exploratoire) et `0 %` à **NON COMMENCÉ** :

$$\frac{100 + 100 + 0 + 0 + 35 + 0 + 25 + 0 + 0 + 0 + 0 + 0}{12} = \frac{260}{12} \approx \mathbf{21{,}7\,\%}$$

*(Estimation équivalente par pondération d'effort ingénierie : ~20 % à 23 %, soit environ **22 %**.)*

---

## 9. Problèmes et risques identifiés

### CRITIQUE

1. **Absence totale du cœur métier et des 5 modules Big Data avancés (RDD, Spark SQL, MLlib, Structured Streaming, GraphX) + Dashboard**
   - *Impact :* À l'état actuel, seules l'ingestion et l'exploration sont faites (~22 %). Le projet ne répond pas encore aux objectifs académiques ni aux livrables attendus.
   - *Solution raisonnable :* Suivre la roadmap séquentielle (section 10) en répartissant les modules entre les 3 étudiants dès que `data/processed/` est généré.

2. **Anomalies non tranchées dans `yellow_tripdata_2026-10.parquet` (risque de biais grave en ML et analytique)**
   - *Impact :* Des dates de `2009` à `novembre 2026`, des durées nulles (`pickup == dropoff`), des montants négatifs (`-828 $`), des distances aberrantes (`234 596` miles) et les zones `264`/`265` fausseraient directement les agrégats horaires, le graphe OD et l'entraînement MLlib.
   - *Solution raisonnable :* Exécuter d'abord un script de diagnostic quantitatif des anomalies (comptage exact de chaque cas), puis fixer des règles de nettoyage explicites et documentées avant toute agrégation.

### HAUTE

3. **Saturation potentielle des 8 Go de RAM sous Windows lors des jointures, du MLlib et du Streaming**
   - *Impact :* Sur un PC Windows avec 8 Go de RAM (dont ~2–3 Go utilisés par l'OS et l'IDE), lancer Spark + un notebook + un navigateur Streamlit simultanément, ou utiliser `cache()` sur les 4,36 M de lignes / faire un cross-join mal maîtrisé, provoquera des `OutOfMemoryError` ou du swapping disque sévère.
   - *Solution raisonnable :* Maintenir `spark.driver.memory=2g` (max `3g`), éviter `cache()` sur le dataset brut complet, filtrer/projeter tôt avant tout `groupBy`, travailler par batchs séquentiels, et ne jamais connecter Streamlit directement aux données brutes ni à Spark.

4. **Risque d'échec des workers Python RDD sous Windows (`Microsoft Store Python` + `PYSPARK_PYTHON` non défini)**
   - *Impact :* Si les DataFrames utilisent la JVM, les transformations RDD Python (`map`, `filter`, `reduceByKey`) lancent des sous-processus Python. Sous Windows 11 avec Python installé via WindowsApps, l'absence de `PYSPARK_PYTHON` / `PYSPARK_DRIVER_PYTHON` provoque fréquemment des erreurs `Python worker failed to connect back` ou de résolution d'exécutable.
   - *Solution raisonnable :* Fixer explicitement `os.environ["PYSPARK_PYTHON"] = sys.executable` et `os.environ["PYSPARK_DRIVER_PYTHON"] = sys.executable` avant la création de la `SparkSession` dans les scripts utilisant les RDD, et vérifier dès un micro-test sur 1 000 lignes.

5. **Intégration GraphX (Scala) sans compilateur `scala` / `sbt` installé**
   - *Impact :* GraphX n'existe pas en PySpark. Sans plan d'interopérabilité clair, l'équipe risque de bloquer tardivement sur la configuration d'un projet Scala/sbt sous Windows.
   - *Solution raisonnable :* Utiliser le pont fichiers Parquet/CSV (`PySpark -> data/processed/graph/ -> spark-shell -i scripts/graphx_analysis.scala -> data/processed/graph_metrics/`), car `spark-shell` et `spark-graphx_2.13-4.2.1.jar` sont déjà embarqués dans PySpark `4.2.1`.

### MOYENNE

6. **Risque de fuite de données (*data leakage*) et d'oubli des heures à demande nulle en MLlib**
   - *Impact :* Utiliser un `randomSplit` sur des séries temporelles, ou exclure les couples `(zone, heure)` ayant 0 prise en charge, surestime artificiellement R² et biaise la prédiction de demande.
   - *Solution raisonnable :* Construire un squelette complet `(258 ou 260 zones × 744 heures d'octobre 2026)` avec `0` explicite pour les créneaux vides, calculer les variables retardées (`lag`) uniquement sur le passé, et splitter chronologiquement.

7. **`requirements.txt` incomplet et décalage avec l'environnement réel**
   - *Impact :* Un autre membre du groupe qui réinstalle le projet via `pip install -r requirements.txt` n'aura ni `streamlit`, ni `plotly`, ni `scikit-learn`.
   - *Solution raisonnable :* Mettre à jour `requirements.txt` au début de l'étape suivante avec les dépendances dashboard réellement retenues.

8. **Projection géographique `EPSG:2263` du Shapefile incompatible avec les cartes web**
   - *Impact :* Plotly/PyDeck/Folium attendent des coordonnées longitude/latitude WGS84 (`EPSG:4326`).
   - *Solution raisonnable :* Créer un référentiel géographique préparé en `EPSG:4326` (GeoJSON simplifié ou GeoParquet) dans `data/processed/`.

### FAIBLE

9. **`README.md` obsolète par rapport à l'état du dépôt**
   - *Impact :* Documente uniquement l'étape 1 et ignore les scripts `01` à `04` et le rapport d'exploration.
   - *Solution raisonnable :* Mettre à jour `README.md` à chaque jalon validé.

10. **Contrôle mineur de cohérence des libellés entre Lookup et Shapefile**
    - *Impact :* `04_check_datasets_consistency.py` vérifie les `LocationID`, pas d'éventuelles différences d'orthographe sur `Zone`/`Borough`.
    - *Solution raisonnable :* Choisir une source de vérité unique pour les noms de zones (le Lookup officiel) lors de la préparation de la table dimensionnelle des zones.

---

## 10. Roadmap recommandée (périmètre NYC uniquement)

Chaque étape dépend strictement des livrables de l'étape précédente et respecte la contrainte de **8 Go de RAM**.

### Étape 3 — Audit quantitatif des anomalies & Nettoyage (`data/processed/trips_clean.parquet`)
- **Objectif :** Quantifier exactement chaque anomalie identifiée à l'étape 2, formaliser les règles de filtrage (fenêtre stricte `2026-10-01` à `2026-10-31`, durée valide `> 0` et réaliste, `trip_distance > 0` et borne max justifiable, montants `>= 0`, gestion explicite des zones `264`/`265` et des `NULL`), enrichir via jointure broadcast avec le Lookup et sauvegarder les trajets propres.
- **Fichiers à créer :** `scripts/05_clean_yellow_taxi.py`, `docs/data_cleaning_report.md`.
- **Technologies :** PySpark DataFrames, Parquet (compression Snappy).
- **Résultat attendu :** `data/processed/yellow_taxi_clean.parquet` + bilan avant/après (taux de rétention détaillé par règle).
- **Tests :** Vérifier `count`, dates min/max strictement en octobre 2026, absence de négatifs/durées nulles, relecture Parquet.
- **Précaution RAM :** `driver.memory=2g`, `shuffle.partitions=8`, aucun `.collect()` sur les trajets, écriture via `coalesce(4)` ou `repartition(4)` pour limiter les petits fichiers sans saturer la mémoire.

### Étape 4 — Préparation géographique & Agrégation spatio-temporelle
- **Objectif :** Préparer le référentiel des zones reprojeté en `EPSG:4326`, générer la table de demande horaire complète `(LocationID × heure)` avec demande nulle incluse, et construire la table des flux origine-destination (OD).
- **Fichiers à créer :** `scripts/06_prepare_taxi_zones.py`, `scripts/07_build_hourly_demand.py`.
- **Technologies :** GeoPandas, PySpark DataFrames, Parquet.
- **Résultat attendu :** `data/processed/taxi_zones_4326.geojson` (géométries simplifiées si besoin pour légèreté), `data/processed/hourly_demand.parquet`, `data/processed/od_flows.parquet`.
- **Tests :** Vérifier que `258 zones × 744 heures = 191 952` lignes sont présentes (ou `260` avec zones spéciales documentées), somme des prises en charge égale au volume nettoyé.
- **Précaution RAM :** Jointure sur la table horaire déjà agrégée (très légère, < 200k lignes).

### Étape 5 — Analytique distribuée : RDD & Spark SQL
- **Objectif :** Couvrir explicitement les exigences pédagogiques RDD et Spark SQL sur les données préparées.
- **Fichiers à créer :** `scripts/08_rdd_analysis.py`, `scripts/09_spark_sql_analysis.py`.
- **Technologies :** Spark RDD (`map`, `filter`, `flatMap`, `reduceByKey`), Spark SQL (`createOrReplaceTempView`, `spark.sql`), Parquet.
- **Résultat attendu :** Indicateurs RDD (distribution horaire/borough, contrôle croisé avec DataFrames) + tables analytiques SQL exportées dans `data/processed/analytics/` (top zones, heures de pointe, semaine vs week-end, flux inter-boroughs).
- **Tests :** Vérifier l'égalité exacte entre résultats RDD et DataFrames/SQL, et vérifier la configuration `PYSPARK_PYTHON` sous Windows.
- **Précaution RAM :** Pour RDD, projeter uniquement les colonnes nécessaires depuis `yellow_taxi_clean.parquet` avant `.rdd` pour limiter la sérialisation Python/JVM.

### Étape 6 — Graphe des flux de mobilité avec GraphX (Scala)
- **Objectif :** Modéliser le réseau NYC (zones = sommets, trajets `PU -> DO` = arêtes orientées pondérées par le nombre de trajets) avec GraphX.
- **Fichiers à créer :** `scripts/10_export_graph_inputs.py`, `scripts/11_graphx_analysis.scala` (exécuté via `spark-shell -i`).
- **Technologies :** PySpark (export sommets/arêtes), Scala & Spark GraphX (`spark-graphx_2.13`).
- **Résultat attendu :** `data/processed/graph/pagerank_zones.csv` (ou Parquet), degrés entrants/sortants et top corridors OD.
- **Tests :** Vérifier cohérence du nombre de sommets/arêtes et conservation de la somme des poids.
- **Précaution RAM :** Le graphe agrégé compte au plus ~260 sommets et < 70 000 arêtes : charge mémoire quasi nulle (< 100 Mo).

### Étape 7 — Prédiction de la demande horaire par zone avec MLlib
- **Objectif :** Prédire `pickup_count` par zone et par heure via `pyspark.ml`.
- **Fichiers à créer :** `scripts/12_train_demand_mllib.py`, `docs/ml_evaluation_report.md`.
- **Technologies :** Spark MLlib (`Pipeline`, `VectorAssembler`, `LinearRegression`, `RandomForestRegressor`, `GBTRegressor`, `RegressionEvaluator`).
- **Résultat attendu :** Features temporelles/lags sans fuite, split chronologique strict (train / validation / test), comparaison des métriques **MAE, RMSE, R²**, prédictions exportées dans `data/processed/ml_predictions.parquet`.
- **Tests :** Vérifier l'absence de fuite temporelle (`max(train_date) < min(val_date) < min(test_date)`), performances supérieures à une baseline naïve (`y(t) = y(t-1)` ou `y(t-24)`).
- **Précaution RAM :** Limiter la profondeur/nombre d'arbres (`maxDepth`, `numTrees`) et travailler sur `hourly_demand.parquet` (~192k lignes), qui tient confortablement dans `2g` de driver memory.

### Étape 8 — Simulation de flux historique avec Structured Streaming
- **Objectif :** Simuler un flux d'arrivée séquentielle des trajets historiques (sans prétendre à du temps réel GPS) et calculer des agrégats par fenêtre temporelle.
- **Fichiers à créer :** `scripts/13_prepare_stream_batches.py`, `scripts/14_structured_streaming_sim.py`.
- **Technologies :** Spark Structured Streaming (`readStream`, `maxFilesPerTrigger`, `withWatermark`, `window`, `writeStream`), Parquet.
- **Résultat attendu :** Rejeu contrôlé par tranches horaires vers un dossier de sortie `data/processed/stream_output/` (ou console/mémoire bornée).
- **Tests :** Vérifier le déclenchement incrémental batch par batch et l'arrêt propre.
- **Précaution RAM :** Utiliser un sous-ensemble de quelques journées découpé en petits fichiers Parquet + `maxFilesPerTrigger=1` + checkpoint dédié.

### Étape 9 — Dashboard interactif Streamlit & Finalisation documentation
- **Objectif :** Restituer l'ensemble des analyses, cartes choroplèthes, résultats GraphX, suivi streaming simulé et prédictions MLlib dans une application web fluide.
- **Fichiers à créer / modifier :** `app/dashboard.py` (ou `dashboard.py`), mise à jour de `requirements.txt` et `README.md`.
- **Technologies :** Streamlit, Plotly / PyDeck, GeoPandas/Pandas (sur fichiers agrégés uniquement).
- **Résultat attendu :** Dashboard multi-onglets fonctionnel démarré par `streamlit run ...`.
- **Tests :** Temps de chargement < 3 s, aucune dépendance à Spark au runtime Streamlit, vérifications visuelles des cartes (`EPSG:4326`) et filtres.
- **Précaution RAM :** Charger uniquement les petits fichiers de `data/processed/` avec `@st.cache_data`.

---

## 11. Conclusion

**Où en sommes-nous exactement ?**  
Le projet se trouve exactement à l'issue de l'**Étape 2 (Exploration technique)** : les 3 datasets bruts officiels d'octobre 2026 sont acquis, vérifiés et documentés (`~22 %` d'avancement global réel), tandis que le pipeline de traitement (`data/processed/`), les 5 modules Big Data avancés (RDD, Spark SQL, MLlib, Structured Streaming, GraphX) et le dashboard Streamlit restent à construire.

**Quelle est la prochaine étape à réaliser ?**  
Démarrer l'**Étape 3 : Audit quantitatif des anomalies et Nettoyage des trajets (`scripts/05_clean_yellow_taxi.py`)**, afin de mesurer exactement l'impact de chaque anomalie (dates hors octobre 2026, durées nulles/négatives, distances/montants aberrants, zones `264`/`265`) et produire un dataset propre et fiable dans `data/processed/`.
