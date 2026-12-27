# Étape 3A — Diagnostic Approfondi des Données Avant Nettoyage

> **DIAGNOSTIC HISTORIQUE — avant nettoyage.** Les propositions et demandes de validation appartiennent au jalon 3A. Les règles appliquées ensuite figurent dans le [rapport 3B](data_cleaning_report.md). État actuel : [consolidation](consolidation_step5.md).

**Projet :** Smart Mobility – Urban Taxi Demand Intelligence Platform  
**Date :** 13 décembre 2026  
**Source analysée :** `data/raw/yellow_taxi/yellow_tripdata_2026-10.parquet` (`4 366 094` lignes × `21` colonnes)  
**Mode d'exécution :** Strictement diagnostique (PySpark `local[*]`, `spark.driver.memory=2g`, `spark.sql.shuffle.partitions=8`, aucun cache massif, aucune modification des données ni des scripts existants).

---

## 1. Résumé des anomalies quantifiées

Sur les **`4 366 094`** trajets du fichier `yellow_tripdata_2026-10.parquet`, le diagnostic confirme que **le fichier est bien un export complet d'octobre 2026 (`99,9992 %` des prises en charge)**, mais présente plusieurs catégories d'anomalies techniques et métier qui doivent être distinguées avant tout filtrage :

| Anomalie | Nombre de lignes | % du dataset | Cause / Nature probable | Impact sur la demande horaire (`PU × heure`) |
| :--- | ---: | ---: | :--- | :--- |
| **Dates `pickup` hors octobre 2026** (`2009-01`, `2026-09`, `2026-11`) | `35` | `0.0008 %` | 1 horloge déréglée (`2009`), 4 fins de sept., 30 débordements nov. | **Élevé si conservées** : crée des créneaux fantômes hors périmètre (2009, nov.). |
| **Timestamps identiques (`pickup == dropoff`, durée = 0 s)** | `53 808` | `1.2324 %` | **`53 546` (`99,5 %`) proviennent de `VendorID = 7`** qui copie l'horodatage `pickup` dans `dropoff`. | **Critique** : supprimer `durée == 0` ferait perdre 100 % des courses valides du `VendorID 7` ! |
| **Durées négatives (`dropoff < pickup`)** | `0` | `0.0000 %` | Aucune ligne concernée. | Aucun. |
| **Durées extrêmes (`> 3 h` / `> 24 h`)** | `912` (`>3h`) / `35` (`>24h`) | `0.0209 %` / `0.0008 %` | Compteur laissé actif plusieurs jours (jusqu'à `591 282 s` = 6,8 jours). | Faible sur le comptage `PU`, fort sur la durée moyenne si non plafonnée. |
| **Distances nulles (`trip_distance == 0`)** | `153 865` | `3.5241 %` | Dont `152 507` ont `durée > 0` et `151 563` ont `fare_amount > 0` (courses réelles ou forfaitaires sans odomètre). | **Moyen à élevé** : beaucoup sont de vraies courses facturées ; à ne pas supprimer aveuglément. |
| **Distances négatives (`trip_distance < 0`)** | `0` | `0.0000 %` | Aucune ligne concernée. | Aucun. |
| **Distances extrêmes (`> 100 mi` / `> 200 mi`)** | `173` / `63` | `0.0040 %` / `0.0014 %` | Bug d'odomètre/GPS (`VendorID = 2`, `RatecodeID = NULL`, ex. `234 596.86 mi` en `11 min` pour `$19.93`). | Nul sur le comptage `PU`, biais énorme sur la distance moyenne. |
| **Montants négatifs (`total_amount < 0`)** | `16 426` | `0.3762 %` | Exclusivement `VendorID = 2` (`9 811` en litige `payment_type=4`, `3 912` cash `2`, `1 623` gratuit `3`, etc.) — régularisations/annulations. | **Moyen** : représente des annulations/litiges comptables (à décider). |
| **Montants nuls (`total_amount == 0` / `fare == 0`)** | `476` / `2 456` | `0.0109 %` / `0.0563 %` | Courses gratuites, tests ou erreurs tarifaires. | Très faible. |
| **Valeurs nulles corrélées (5 champs compteur)** | `1 324 730` | `30.3413 %` | Courses `payment_type = 0` issues d'applications/e-hail (`request_source` renseigné sur `1 324 368` d'entre elles). | **Critique** : ce sont de **vraies prises en charge** ; supprimer ces `NULL` détruirait 30,34 % de la demande ! |
| **Zone `264` (`Unknown`)** | `4 408` PU / `4 979` DO | `0.1010 %` / `0.1140 %` | GPS/zone non identifiée. | **Hors carte** (pas de polygone Shapefile) ; à comptabiliser globalement mais exclure de la modélisation par zone géographique. |
| **Zone `265` (`Outside of NYC`)** | `2 002` PU / `20 781` DO | `0.0459 %` / `0.4760 %` | Départs ou arrivées hors NYC (ex. aéroports -> banlieue/NJ). | **Important** : `20 781` déposes `DO=265` ont un `PULocationID` NYC valide (ex. JFK `132 -> 265` : `6 520` trajets) ! |
| **IDs hors Lookup (`<= 0` ou `> 265` ou `NULL`)** | `0` | `0.0000 %` | Tous les `PULocationID` et `DOLocationID` existent dans le Lookup. | Aucun. |

---

## 2. Analyse détaillée de la cohérence temporelle

### Bornes globales observées
- **`tpep_pickup_datetime`** : du **`2009-01-01 14:42:52`** au **`2026-11-06 22:34:43`**
- **`tpep_dropoff_datetime`** : du **`2009-01-01 15:17:16`** au **`2026-11-06 22:59:09`**

### Répartition précise de `tpep_pickup_datetime` par période

| Période (`année-mois`) | Nombre de lignes | % du total | Statut / Interprétation |
| :--- | ---: | ---: | :--- |
| **`2009-01`** | `1` | `0.00002 %` | Anomalie d'horloge taximètre (voir ci-dessous). |
| **`2026-09`** | `4` | `0.00009 %` | Courses du `30 sept. 2026` entre `23:47:46` et `23:58:45` (dont 2 terminées le `1er oct.`). |
| **Total avant octobre 2026** | **`5`** | **`0.00011 %`** | Hors fenêtre cible. |
| **`2026-10` (Octobre 2026)** | **`4 366 059`** | **`99.99920 %`** | **Cœur légitime du dataset (31 jours complets présents).** |
| **`2026-11`** | `30` | `0.00069 %` | Débordements du `1er` au `6 novembre 2026` (`VendorID = 2`). |
| **Total après octobre 2026** | **`30`** | **`0.00069 %`** | Hors fenêtre cible. |
| **TOTAL** | **`4 366 094`** | **`100.00000 %`** | — |

### Répartition de `tpep_dropoff_datetime`
- Avant `2026-10-01` : **`3`** lignes (la ligne 2009 + 2 courses du 30 sept. terminées avant minuit).
- En `2026-10` : **`4 362 194`** lignes (`99.9107 %`).
- Le `2026-11-01` : **`3 882`** lignes (`0.0889 %`) — principalement des courses légitimes prises en charge tard le `31 octobre` (ex. Halloween soir) et déposées après minuit !
- À partir du `2026-11-02` : **`15`** lignes (`0.0003 %`).

### Distribution journalière en octobre 2026
Les **31 jours du mois d'octobre 2026** sont tous complets et cohérents :
- **Minimum journalier** : **`100 435`** trajets le `2026-10-12` (lundi férié — Columbus Day).
- **Maximum journalier** : **`168 748`** trajets le `2026-10-31` (samedi d'Halloween).
- **Volume quotidien typique** : entre ~`114 000` et `162 000` trajets/jour.

### Preuve sur la date de `2009` : anomalie d'horloge et non donnée historique
La seule ligne datée de `2009-01-01` présente :
- `VendorID = 2`, `pickup = 2009-01-01 14:42:52`, `dropoff = 2009-01-01 15:17:16` (durée `34 min 24 s`)
- `PULocationID = 138` (LaGuardia Airport) -> `DOLocationID = 237` (Upper East Side South)
- `trip_distance = 11.02` miles, `fare_amount = 44.30 $`, `total_amount = 63.31 $`, `cbd_congestion_fee = 0.0`

Un trajet LaGuardia → Upper East Side de `11,02` miles facturé `44,30 $` correspond à la grille tarifaire contemporaine (2023–2026) et non aux tarifs de 2009 (~`28 $`). De plus, le logging par `LocationID` TLC n'existait pas en 2009 sous cette forme. Il s'agit donc bien d'une **réinitialisation d'horloge embarquée (`2009-01-01`)** sur une course récente, et **non d'une erreur générale de période du fichier**.

---

## 3. Statistiques précises des autres anomalies

### A. Durées de trajet (`dropoff - pickup`)
- `duration_sec < 0` : **`0`** (`0.0000 %`)
- `duration_sec == 0` : **`53 808`** (`1.2324 %`) — dont **`53 546`** pour `VendorID = 7` (sur `53 546` trajets au total pour ce vendeur, soit **`100,00 %`** ! Parmi eux, `52 420` ont `trip_distance > 0` et `53 546` ont `fare_amount > 0`).
- `0 < duration_sec < 60 s` : **`38 782`** (`0.8883 %`)
- `duration_sec > 3 h` (`10 800 s`) : **`912`** (`0.0209 %`)
- `duration_sec > 6 h` (`21 600 s`) : **`705`** (`0.0161 %`)
- `duration_sec > 24 h` (`86 400 s`) : **`35`** (`0.0008 %`, max = `591 282 s` soit `6,84 jours`).

### B. Distances (`trip_distance`)
- `trip_distance < 0` : **`0`** (`0.0000 %`)
- `trip_distance == 0` : **`153 865`** (`3.5241 %`), dont `152 507` avec `durée > 0` et `151 563` avec `fare_amount > 0`.
- `trip_distance > 50 mi` : **`952`** (`0.0218 %`)
- `trip_distance > 100 mi` : **`173`** (`0.0040 %`)
- `trip_distance > 200 mi` : **`63`** (`0.0014 %`)
- `trip_distance > 1 000 mi` : **`51`** (`0.0012 %`, max = `234 596.86 mi`).

### C. Montants financiers
- `fare_amount < 0` : **`15 804`** (`0.3620 %`) | `fare_amount == 0` : **`2 456`** (`0.0563 %`) | `fare_amount > 500` : **`67`** (`0.0015 %`)
- `total_amount < 0` : **`16 426`** (`0.3762 %`) | `total_amount == 0` : **`476`** (`0.0109 %`) | `total_amount > 1 000` : **`7`** (`0.0002 %`)
- Autres champs négatifs : `improvement_surcharge` (`16 167`), `mta_tax` (`15 504`), `congestion_surcharge` (`13 323`), `cbd_congestion_fee` (`10 995`), `extra` (`8 161`), `Airport_fee` (`2 474`), `tolls_amount` (`1 323`), `tip_amount` (`323`).
- Origine des `total_amount < 0` (`16 426` lignes, **100 % sur `VendorID = 2`**) : `payment_type = 4` Dispute (`9 811`), `payment_type = 2` Cash (`3 912`), `payment_type = 3` No charge (`1 623`), `payment_type = 1` Credit card (`1 046`), `payment_type = 0` (`34`).

### D. Valeurs nulles et co-occurrences
L'analyse croisée révèle un **schéma structurel net à 2 régimes** :
1. **Courses compteur traditionnelles (`3 041 364` lignes = `69.66 %`)** : `VendorID` `1` (`659 935`), `2` (`2 327 883`) et `7` (`53 546`). Aucun `NULL` sur les 5 champs compteur ; `request_source` est `NULL`.
2. **Courses dispatch / e-hail (`1 324 730` lignes = `30.34 %`)** : coïncident **exactement** avec `payment_type = 0` (`1 324 730` lignes). Elles ont `NULL` simultanément sur `passenger_count`, `RatecodeID`, `store_and_fwd_flag`, `congestion_surcharge` et `Airport_fee`. Sur ce total, `1 324 368` ont un `request_source` renseigné (`HV0003`: `751 592`, `HV0005`: `485 538`, `A`: `76 191`, `EH0004`: `10 202`, `CC`: `573`, `EH0010`: `272`), et seulement `362` lignes (`VendorID = 1`) ont `NULL` sur les 6 colonnes.

### E. Zones `264`, `265` et trajets intra-zone (`PU == DO`)
- `PULocationID == 264` : **`4 408`** (`0.1010 %`) | `DOLocationID == 264` : **`4 979`** (`0.1140 %`) | Les deux `264` : **`1 857`**
- `PULocationID == 265` : **`2 002`** (`0.0459 %`) | `DOLocationID == 265` : **`20 781`** (`0.4760 %`) | Les deux `265` : **`1 528`**
- Au moins `PU` ou `DO` dans `{264, 265}` : **`28 751`** (`0.6585 %`)
- Trajets `PULocationID == DOLocationID` : **`175 229`** (`4.0134 %`), dont `30 764` (`17,56 %` des `PU==DO`) ont `trip_distance == 0`.
- Top flux vers `265` (`Outside of NYC`) : `132 -> 265` (JFK Airport vers hors NYC : `6 520`), `138 -> 265` (LaGuardia vers hors NYC : `1 799`). Ce sont des prises en charge tout à fait réelles dans les aéroports de NYC !

---

## 4. Exemples réels de données problématiques

- **Horloge 2009** : `VendorID=2 | 2009-01-01 14:42:52 -> 15:17:16 | 11.02 mi | PU=138, DO=237 | fare=44.3, total=63.31`
- **Débordement novembre (`pickup >= 2026-11-01`)** : `VendorID=2 | 2026-11-06 22:34:43 -> 22:59:09 | 4.66 mi | PU=162, DO=231 | fare=25.4, total=37.38`
- **VendorID 7 (`pickup == dropoff`)** : `VendorID=7 | 2026-10-08 18:28:22 -> 18:28:22 | 7.98 mi | PU=246, DO=228 | fare=42.2, total=52.45`
- **Distance aberrante (GPS glitch)** : `VendorID=2 | 2026-10-08 23:46:00 -> 23:57:00 (660 s) | 234 596.86 mi | PU=90, DO=79 | fare=15.18, total=19.93`
- **Durée multi-jours (`> 6 jours`)** : `VendorID=2 | 2026-10-19 14:46:02 -> 2026-10-26 11:00:44 (591 282 s) | 0.88 mi | total=21.30`
- **Montant négatif (Dispute)** : `VendorID=2 | 2026-10-25 23:20:58 | payment_type=4 | 0.0 mi | PU=138, DO=138 | fare=-820.0, total=-828.0`
- **Montant extrême sans distance** : `VendorID=7 | 2026-10-23 15:41:24 | payment_type=3 | 0.0 mi | PU=138, DO=138 | fare=8888.88, total=8904.84`

---

## 5. Impact sur notre problématique Smart Mobility

1. **Prédiction de la demande horaire (`PULocationID × heure`)** :
   - Conserver les `35` lignes hors octobre 2026 créerait des créneaux isolés incohérents (`2009`, `nov. 2026`).
   - En revanche, supprimer `passenger_count IS NULL` (`30,34 %`), `duration == 0` (`VendorID = 7`, `1,23 %`) ou `trip_distance > 100` (`0,004 %`) **amputerait sévèrement et artificiellement** le volume réel de prises en charge !
   - Les `20 781` trajets avec `DOLocationID = 265` (dont `6 520` départs de JFK et `1 799` de LaGuardia) représentent une **demande réelle de prise en charge** dans les zones NYC ; les supprimer biaiserait la prédiction de demande des aéroports.
2. **Analyse GraphX (flux `PU -> DO`)** :
   - Les zones `264` et `265` n'ont pas de géométrie dans le Shapefile : pour la cartographie choroplèthe des flux, il faudra filtrer sur les `258`–`263` zones géographiques, tandis que pour l'analyse de graphe OD, les nœuds `264`/`265` doivent être soit exclus proprement, soit isolés comme nœuds externes.
3. **Statistiques économiques et vitesses (Spark SQL / Dashboard)** :
   - Les `16 426` montants négatifs, `63` distances `> 200 mi` et `912` durées `> 3 h` faussent fortement les moyennes et écarts-types (`trip_distance` `stddev = 411.37` à cause de 51 outliers !).

---

## 6. Règles de nettoyage proposées (non appliquées à ce stade)

### A. Lignes à supprimer obligatoirement (socle commun de validité des prises en charge)
1. **Fenêtre temporelle cible sur la prise en charge** : supprimer `tpep_pickup_datetime < '2026-10-01 00:00:00'` ou `>= '2026-11-01 00:00:00'` (`35` lignes, `0.0008 %`). *(Les courses commencées le `31/10` et terminées le `01/11` sont **conservées** car la prise en charge a bien eu lieu en octobre).*
2. **Champs critiques manquants ou identifiants invalides** : supprimer si `tpep_pickup_datetime IS NULL`, `PULocationID IS NULL`, `DOLocationID IS NULL` ou hors `[1, 265]` (`0` ligne actuellement, garde-fou de pipeline).
3. **Durée strictement négative** : supprimer si `tpep_dropoff_datetime < tpep_pickup_datetime` (`0` ligne actuellement, garde-fou).

### B. Lignes à conserver impérativement pour la demande horaire
1. **Courses e-hail / `payment_type = 0` avec champs compteur `NULL`** (`1 324 730` lignes, `30.34 %`) : prises en charge réelles à conserver intégralement pour le comptage `PU × heure`.
2. **Courses `VendorID = 7` avec `pickup == dropoff`** (`53 546` lignes, `1.23 %`) : prises en charge réelles avec distance/montant valides ; conserver pour la demande, mais **ne pas utiliser `duration_sec`** calculée sur `VendorID = 7` dans les analyses de durée/vitesse (marquer `duration_min = NULL` lorsque `VendorID == 7` ou `duration_sec == 0`).
3. **Courses avec distance aberrante (`> 100 mi`) mais pickup valide** (`173` lignes) : conserver la prise en charge pour la demande, et mettre `trip_distance` à `NULL` (ou filtrer uniquement dans la vue économique/vitesse).

### C. Colonnes facultatives pouvant rester nulles
- `passenger_count`, `RatecodeID`, `store_and_fwd_flag`, `congestion_surcharge`, `Airport_fee`, `request_source` : **conserver les `NULL`** (et éventuellement ajouter un booléen dérivé `is_ehail = (request_source IS NOT NULL)` pour l'analyse).

### D. Règles nécessitant une décision métier avant implémentation (Étape 3B)
1. **Montants négatifs (`total_amount < 0`, `16 426` lignes = `0.38 %`)** et `total_amount <= 0` (`16 902` lignes = `0.39 %`) :
   - *Option recommandée :* exclure les montants `<= 0` (litiges/annulations/tests) du dataset analytique propre si l'on considère une annulation comme une course non réalisée, **ou** les conserver dans la table brute de demande et les exclure uniquement des KPIs financiers. *(À trancher avec l'équipe).*
2. **Courses `trip_distance == 0` ET `duration_sec == 0` (`1 358` lignes hors `VendorID=7` / total `153 865` avec `dist=0`)** :
   - *Option recommandée :* supprimer uniquement le sous-ensemble clairement invalide (`trip_distance == 0 AND total_amount <= 0`, ~`1 000`–`2 300` lignes) et conserver les courses `trip_distance == 0` ayant un tarif positif (forfaits / attentes), tout en excluant `trip_distance == 0` des calculs de vitesse moyenne.
3. **Zones spéciales `264` (`Unknown`) et `265` (`Outside of NYC`)** :
   - *Option recommandée (architecture à 2 niveaux)* :
     - **Prise en charge (`PULocationID`)** : exclure `PU IN (264, 265)` (`6 410` lignes = `0.15 %`) de la grille de prédiction géographique MLlib et des cartes (aucune géométrie NYC), tout en conservant le chiffre global pour le bilan.
     - **Dépôt (`DOLocationID`)** : **conserver** les courses ayant un `PULocationID` valide (`1..263`) et `DOLocationID = 265` (ex. `132 -> 265` depuis JFK) pour le comptage de la **demande en prise en charge** et les statistiques de départ, et ne filtrer `DO IN (264, 265)` que pour la cartographie des flux `PU -> DO` et GraphX sur zones cartographiées.
4. **Seuils de vraisemblance analytique (durée & distance)** : fixer par exemple `duration_sec <= 10 800` (3 h) et `trip_distance <= 100` miles pour les statistiques de durée/tarif, sans rejeter les prises en charge si les timestamps sont valides (ou marquer via un flag `is_outlier_metrics`).

---

## 7. Décisions à valider avant l'étape 3B

1. **Sort des `16 426` lignes à montant négatif (`payment_type` 4/2/3)** : les supprimer comme annulations/disputes, ou les exclure uniquement des calculs financiers ?
2. **Sort des `153 865` lignes à `trip_distance == 0`** : conserver celles avec `fare_amount > 0` pour le comptage de demande, ou appliquer un seuil minimal (`trip_distance > 0` ou `duration > 60s`) ?
3. **Périmètre des zones MLlib & GraphX** : valider l'exclusion de `PULocationID IN (264, 265)` pour MLlib et la conservation de `DOLocationID = 265` pour le comptage des départs (notamment aéroports).
4. **Gestion des outliers extrêmes (`trip_distance > 100 mi`, `duration > 3 h`, `total_amount > 500 $`)** : flagger (`NULL` / booléen) pour préserver le volume de demande, ou filtrer directement ?

---

## 8. Recommandation finale

**OUI — nous pouvons passer au nettoyage (Étape 3B) sans retélécharger les données.**

Le fichier `yellow_tripdata_2026-10.parquet` n'est ni corrompu ni mal nommé : **`99,9992 %` (`4 366 059 / 4 366 094`)** des trajets appartiennent exactement à octobre 2026 sur les 31 jours complets. Les 35 dates hors octobre (dont 1 anomalie d'horloge `2009-01-01`), les `pickup == dropoff` du `VendorID 7`, les 30,34 % de `NULL` liés aux applications (`payment_type = 0`) et les quelques valeurs financières/odomètre aberrantes sont désormais **parfaitement compris et quantifiés**. Une fois les 4 décisions métier ci-dessus validées, l'étape 3B (`05_clean_yellow_taxi.py`) pourra être développée sereinement.
