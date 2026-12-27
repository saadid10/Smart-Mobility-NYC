# AUDIT-01 — Audit technique et scientifique global

**Date :** 15 décembre 2026. **Périmètre :** projet local tel que présent sur disque ; aucun fichier existant modifié, aucun Spark relancé, aucun entraînement, aucune acquisition réseau. Les chiffres marqués « recalculé » proviennent de lectures PyArrow ou des tests exécutés pendant cet audit ; les autres proviennent des rapports et manifestes de runs conservés. Les chemins de données cités sont relatifs à la racine du projet.

## 1. Verdict exécutif

**GO SOUS CONDITIONS pour l'acquisition 8A ; pas encore GO pour reconstruire les agrégats et réentraîner sur plusieurs mois.** Aucun P0 démontré sur les résultats d'octobre. Les contrôles de conservation, le split chronologique et la correction causale ML sont sérieux. Avant une nouvelle transformation multi-mois, il faut figer une convention temporelle testable, notamment au changement d'heure. Avant une acquisition reproductible, il faut fixer explicitement les mois et conserver URL, taille, date de téléchargement et empreinte SHA-256. Un environnement Python stable et des sorties versionnées sont nécessaires avant une reproduction par un tiers. L'architecture actuelle est adaptée comme prototype local à un mois ; elle comporte des constantes et chemins propres à octobre.

## 2. Méthode, commandes et limites des contrôles

- Inventaire ciblé avec `rg --files`, `rg -n`, PowerShell `Get-ChildItem`/`Get-Content` ; inspection des scripts 1–7, README, backend, frontend, manifestes.
- Lecture PyArrow sans Spark des métadonnées et colonnes utiles des Parquet raw, clean, grille horaire, prédictions, Graphe et Streaming. Aucun jeu de 4,36 M de lignes n'a été chargé dans Pandas. Les empreintes brutes indiquées plus bas ont été calculées maintenant, pas enregistrées lors de l'acquisition.
- Comparaison des 24 fichiers de rejeu avec leurs copies d'entrée, puis de chaque cumul source avec le snapshot de même rang et le résumé JSON ; comparaison du dernier cumul avec `batch_reference.parquet`. Comptage des fichiers numériques `checkpoint/offsets` et `checkpoint/commits`.
- Recalcul des erreurs ML à partir de l'export **arrondi** `ml_predictions.parquet`, sans réentraînement. Les métriques pré-arrondi restent celles du rapport d'exécution.
- Tests exécutés : `pytest -q -p no:cacheprovider tests/test_api.py` depuis `backend/` avec Python 3.11.9 et `PYTHONDONTWRITEBYTECODE=1` : **7 réussis, 4,89 s** ; `npm.cmd run lint` depuis `frontend/` : **code 0**. Aucun build React ni lancement serveur effectué.
- Les contrôles historiques plus larges de 6D/7D (ex. recalcul indépendant de chaque métrique de sommet, journaux source compactés) sont cités comme preuves documentées, sans être faussement attribués à ce nouvel audit. Un test de panne brutale ou de cluster n'existe pas.

## 3. Architecture réellement implémentée

```mermaid
flowchart LR
  TLC[NYC TLC officiel] --> RAW[data/raw : Parquet, lookup, géométries]
  RAW --> CLEAN[05 nettoyage / 06 géométries]
  CLEAN --> GRID[07 grille horaire : 263 x 744]
  CLEAN --> RDD[08 RDD : analyse pédagogique]
  CLEAN --> SQL[09 Spark SQL]
  GRID --> ML[10 MLlib : GBT/RF, modèle et prédictions]
  CLEAN --> GX[11 export OD / 12 Scala GraphX]
  CLEAN --> REPLAY[13/15 rejeu historique]
  REPLAY --> SS[14 Structured Streaming : 24 états, checkpoint]
  SS --> MON[16 export Monitor JSON]
  GRID --> API[FastAPI Overview]
  ML --> API
  API --> UI[React Overview Dark Data Intelligence]
  GX -. contrat documentaire .-> FUTURE[Mobility Network prévu]
  MON -. contrat documentaire .-> FUTURE2[Streaming Monitor prévu]
  ML -. page prévue .-> FUTURE3[AI Forecasting prévu]
  GRID -. page prévue .-> FUTURE4[Demand Analytics prévu]
```

La séparation physique `data/raw`, `data/processed`, `scripts`, `docs`, `backend`, `frontend` est claire. Spark produit des artefacts ; FastAPI lit de petits Parquet/GeoJSON via PyArrow sans démarrer Spark ; React consomme l'API. GraphX et Streaming disposent de runs versionnés et de manifestes. Le modèle et les prédictions ML courants restent à des chemins fixes, avec les sorties pré-correction causale archivées sous `data/processed/archive_step5_pre_causal/`. L'API sélectionne ces chemins fixes dans `backend/app/core/config.py:3-7` ; **aucun mécanisme de sélection de run validé** n'y est implémenté. La page Overview est la seule page active (`frontend/src/App.tsx`) ; les autres entrées de navigation sont désactivées. L'ancien `frontend/src/data/overview.fixture.ts` n'est référencé par aucun import trouvé : candidat au nettoyage ultérieur, sans impact d'exécution. Les rapports historiques marqués « final » avant correction doivent être lus avec les documents récents ; le README signale ce point.

## 4. Data Engineering — étapes 1 à 3

Le téléchargeur `scripts/download_data.py:109-150,197-269,319-441` découvre les liens sur le portail TLC officiel, télécharge par flux vers `.part`, vérifie la taille disponible et lit les métadonnées Parquet. Les sources sont conservées dans `data/raw/`. Il ne persiste cependant ni URL effectivement résolue ni SHA-256 au moment du téléchargement ; sans `--month`, il choisit le dernier mois disponible (`:144`). Empreintes **calculées dans cet audit** : Yellow octobre `c6f2b92a084aaea876f54fe191c0b0059fac657ffa9fc7435289ae96e1318368`, lookup CSV `1a99e105092230f8620f301edcca7f80d3080642ff404d28ed957d3fa222c8ed`, shapefile ZIP `f6d711917bb4340f8f644d5366c51665489eb2d426dd1a4a55677721ae5adf17`. Elles prouvent l'état local actuel, pas son identité avec un téléchargement officiel passé. Aucun inventaire exhaustif des secrets binaires n'a été réalisé ; la recherche textuelle ciblée dans scripts/backend/frontend/src/docs/README n'a pas révélé de clé.

| Contrôle direct PyArrow | Résultat |
| --- | ---: |
| Lignes raw / clean / grille | 4 366 094 / 4 366 059 / 195 672 |
| Exclusions raw→clean | 35, documentées comme hors mois dans `docs/data_cleaning_report.md` |
| Pickups géographiques / zones spéciales 264–265 | 4 359 650 / 6 409 |
| Zones géographiques distinctes / heures distinctes | 263 / 744 |
| Clés zone-date-heure uniques / cellules à zéro | 195 672 / 88 746 |
| Somme des cellules de demande | 4 359 650 |

Le nettoyage conserve les trajets ayant pickup dans le mois, identifiants PU/DO entre 1 et 265 et dropoff absent ou non antérieur au pickup (`scripts/05_clean_yellow_taxi.py:129-140`). Les anomalies de montant, distance et durée sont marquées et neutralisées dans des champs analytiques, tandis que le pickup est conservé (`:175-225`) ; c'est défendable pour **compter la demande**, mais ces lignes ne doivent pas alimenter naïvement des mesures de prix ou durée. Le rapport de nettoyage relève notamment 16 426 montants négatifs conservés, 153 865 distances non positives/absentes et 53 807 durées invalides. L'ID 1 EWR appartient aux 263 zones géométriques ; 264/265 sont spéciaux et exclus de la grille. Le lookup TLC peut contenir 265 IDs sans impliquer 265 polygones. Aucune clé de course unique n'est présente : une égalité de lignes ne démontre pas un doublon physique et aucune déduplication automatique n'est justifiée. Le script de grille (`scripts/07_build_hourly_demand.py:88-152`) réalise un `crossJoin` borné zones × heures puis remplit les zéros ; le volume mesuré confirme le produit 263 × 744.

Schémas contrôlés : le brut TLC porte `tpep_pickup_datetime` Parquet `TIMESTAMP(isAdjustedToUTC=false, microseconds)` ; le clean expose via PyArrow `tpep_pickup_datetime: timestamp[us]`, `pickup_hour: timestamp[ns]`, `pickup_date: date32`, `pickup_hour_of_day: int32`, `PULocationID/DOLocationID: int32`, `is_valid_nyc_pu: bool`. La grille expose `pickup_hour: timestamp[ns]`, `pickup_date: date32`, `hour: int32`, `PULocationID: int64`, `pickup_count: int64`. Les types d'identifiants diffèrent entre clean et grille, sans perte observée pour 1–265 mais à documenter dans les contrats.

## 5. RDD et Spark SQL — étape 4

`scripts/08_rdd_analysis.py:69-172` transforme effectivement une projection en `.rdd`, puis utilise `filter`, `map`, `reduceByKey`, `count`, `take`, `collect` borné aux boroughs et aux 24 heures ; il compare ses sommes à la grille (`:176-193`). Le rapport étape 4 indique 120,46 s, dont plusieurs parcours complets de ~11–25 s. Le RDD Python sert la démonstration académique, mais les actions répétées sans cache déclenchent plusieurs scans ; ne pas en faire le moteur de production multi-mois. `scripts/09_spark_sql_analysis.py:64-120,215-286,388-408` exécute de vraies requêtes SQL sur vues temporaires, compare aux mêmes 4 359 650 pickups et borne les tops avec `LIMIT`. Son helper `run_timed_sql` fait `collect()` puis recrée un DataFrame de résultat (`:39-47`) : sûr **pour les requêtes actuelles** petites/bornées, à garder sous contrôle si ajout de requêtes non bornées. Q6 et l'affichage représentent le coût mesuré le plus fort (rapport : 53,56 s de calcul SQL, 311,32 s de script total). Les parts et moyennes du rapport SQL sont conditionnées aux pickups géographiques et aux valeurs analytiques non nulles ; ne pas mélanger leurs dénominateurs avec tous les trajets clean. `local[*]`, driver 2 Go, 8 partitions SQL (`scripts/08_rdd_analysis.py:33-38`, `09_spark_sql_analysis.py:28-33`) sont plus agressifs que la configuration 7C sur 8 Go. L'extension devrait exécuter ces analyses séquentiellement et privilégier SQL/DataFrame plutôt que multiplier les actions RDD.

## 6. Audit scientifique ML — étape 5

### Méthode et causalité

`scripts/10_train_demand_mllib.py:123-172` calcule les lags 1/2/24/168 heures et les moyennes sur les **heures antérieures** (`rowsBetween(-3,-1)`, `(-24,-1)`, moyenne cumulative `unboundedPreceding` à `-1`) par zone. Le warm-up commence le 1er octobre, l'apprentissage évalué le 8. Le code démontre la causalité de `zone_cum_mean` pour une zone (`:248-283`) ; le rapport de correction consigne le rechargement du PipelineModel et `max_diff=0` sur 22 881 lignes Test. La partition des 576 heures évaluées est chronologique : Train 403 h (8 oct. 00h–24 oct. 18h, 105 989 cellules), Validation 86 h (24 oct. 19h–28 oct. 08h, 22 618), Test 87 h (28 oct. 09h–31 oct. 23h, 22 881), voir `:289-322`. Le pipeline d'encodeurs est **fit sur Train seul** (`:364`) ; les hyperparamètres sont classés sur RMSE Validation (`:433-463`). Aucune fuite de cible dans les features inspectées. La stratégie est **rolling one-step-ahead** : au temps t, les valeurs réalisées jusqu'à t−1 sont supposées disponibles. Ce n'est pas une prévision autonome à 24/168 h ; le dire dans la page AI Forecasting. Le PipelineModel contient l'encodage et le GBT, mais attend les lags/moyennes/calendrier préparés ; son chargement seul sur des trajets bruts ne suffit pas. L'arrondi/export des prédictions est aussi hors PipelineModel.

### Scores existants et recalcul de l'export

| Méthode | RMSE Validation rapportée | MAE Test | RMSE Test | R² Test |
| --- | ---: | ---: | ---: | ---: |
| GBT retenu | 11,296 | 4,858 avant arrondi ; **4,859 recalculé sur export** | 13,704 | 0,9593 |
| Random Forest | voir `docs/step5_ml_report.md` | 4,971 | 15,029 | 0,9511 |
| Baseline `lag_24h` | — | 6,569 | 20,263 | 0,9111 |
| Baseline `lag_168h` | **10,015**, meilleure que GBT | 5,173 | 14,497 | 0,9545 |

Sur Validation, la baseline hebdomadaire a également MAE 3,641 contre 3,853 pour GBT. Le cycle hebdomadaire est une hypothèse plausible, **non une preuve causale** du classement. Le choix du GBT parmi les candidats ML est conforme à la règle de RMSE Validation mais ne démontre pas sa supériorité sur toutes les baselines sur Validation. Sur Test, il améliore les deux baselines en RMSE ; l'analyse répétée d'octobre rend ce Test connu pour les décisions futures.

Erreurs **recalculées** sur les 22 881 prédictions Test sauvegardées et arrondies (biais = prédiction − réel) :

| Sous-population | n | MAE | RMSE | Biais | R² si pertinent |
| --- | ---: | ---: | ---: | ---: | ---: |
| Toutes zones | 22 881 | 4,859 | 13,704 | −0,319 | 0,9593 |
| Manhattan | 6 003 | **14,018** | 25,323 | −0,725 | 0,942 |
| Bronx | 3 741 | 0,813 | 1,333 | — | 0,341 |
| Brooklyn | 5 307 | 1,990 | — | — | 0,786 |
| Queens | 6 003 | 2,164 | — | — | 0,955 |
| EWR | 87 | 0,914 | — | — | 0,027 |
| Staten Island | 1 740 | 0,203 | — | +0,115 | −0,406 |
| Réel = 0 | 9 908 | 0,432 | 0,733 | +0,432 | indéfini |
| Réel > 0 | 12 973 | 8,240 | 18,189 | −0,892 | — |
| Réel 100–249 | 1 565 | 24,406 | — | — | — |
| Réel ≥ 250 | 508 | **45,992** | 61,407 | **−20,896** | — |

L'échelle de demande explique une partie des contrastes : un MAE faible sur les zones presque nulles ne signifie pas une meilleure utilité métier. R² est instable lorsque la variance locale est minime (EWR, Staten Island) ; ne pas le comparer naïvement au R² global. La zone 237 a demande moyenne 322,5/h, MAE 34,837 et biais −24,484 ; zone 236 MAE 36,325 ; les heures 23h et 22h ont les MAE les plus élevés (8,049 et 7,681). Le 31 octobre a MAE 6,503 et RMSE 17,709 contre 3,739/10,676 le 29. Les 10 % de cellules les plus chargées (seuil observé 87 pickups) ont MAE 28,478. **Le R² global masque une erreur absolue substantielle sur les pointes et les zones centrales.** Aucun MAPE calculé car 9 908 cibles sont nulles. Les anciens résultats pré-correction causale sont archivés ; ne pas les comparer comme s'ils étaient le modèle courant.

### Protocole recommandé pour août–octobre et nouveau Test

Ajouter août et septembre est pertinent pour observer saisonnalité et disponibilité des lags, sous réserve que les fichiers officiels existent et que les mois soient traités avec la même règle temporelle. Définir **avant tout entraînement** un Test ultérieur inédit (par exemple une période du mois suivant si données officielles et calendrier disponibles), gelé pour toutes les méthodes. Si seules les trois mensualités août–octobre sont disponibles, présenter octobre comme **Test déjà exploré** et utiliser des fenêtres glissantes août→septembre, août+début septembre→fin septembre, puis septembre→octobre pour sélection/robustesse ; ne pas appeler le score d'octobre une évaluation vierge. Comparer historique court vs long et baselines lag24/lag168 sur les **mêmes couples zone-heure**, le même warm-up et la même cible, sans faire entrer les heures Validation/Test dans `fit`. Garder une seule définition de one-step-ahead, reporter MAE/RMSE/R² et erreurs par strates ; pour un horizon de plusieurs heures, définir un protocole séparé sans lags réels futurs. Une ou deux fenêtres temporelles supplémentaires suffisent sur 8 Go ; entraînements séquentiels, petit espace d'hyperparamètres, artefacts versionnés.

## 7. GraphX — étape 6

Lecture indépendante des Parquet du run 6B `data/processed/graph/2026-10/20261214T195654Z-a41f309d/` : **263 sommets**, **37 135 arêtes**, somme `trip_count` **4 337 309**, 580 lignes de motifs exclus. `graph_summary.json` du run 6C donne 247 boucles, 36 888 arêtes hors boucles, 171 843 trajets en boucle, 6 composantes faibles, dont 5 sommets isolés (103, 104, 105, 110, 199), 263 métriques de sommet et 20 principaux corridors ; cardinalités Parquet vérifiées ici. Conservation documentée : 4 366 059 = 6 409 pickups hors graphe + 22 341 destinations hors graphe avec PU valide + 4 337 309 trajets du graphe ; 4 359 650 = 22 341 + 4 337 309. Le rapport 6D a recalculé sommet par sommet les strengths/degrés/composantes ; **ce recalcul détaillé n'a pas été réexécuté ici**. Dans `scripts/12_graphx_analysis.scala:116-131,271-274`, `in/out_strength` pondèrent par trajets et comprennent les boucles ; `in/out_degree` comptent les voisins distincts hors boucles ; PageRank `staticPageRank(20,0.15)` est topologique, non pondéré par flux, et ne signifie pas « zone la plus demandée ». Les corridors OD sont dirigés : 237→236 (29 766) diffère de 236→237 (25 542). Les sorties existantes (sommets, métriques, arêtes, corridors, résumé) suffisent à une page Mobility Network professionnelle **mensuelle** sans nouveau calcul GraphX ; elles ne fournissent pas un réseau horaire. Aucun nouvel algorithme de graphe requis.

## 8. Structured Streaming — étape 7

`scripts/14_run_structured_streaming.py:179-227` utilise réellement `readStream` avec schéma explicite et `maxFilesPerTrigger=1`, agrégation stateful, `writeStream.outputMode('complete').foreachBatch(...)`, déclenchement toutes les 2 s et checkpoint par run. Les fichiers horaires sont publiés séquentiellement. `save_snapshot` publie un état complet associé au `batch_id` par dossier temporaire et remplacement ; l'état final est marqué seulement après vérification batch. Aucun watermark ne supprime des événements historiques. L'heure historique `timestamp_ntz` et les colonnes civiles `pickup_date`/`pickup_hour_of_day` gouvernent l'agrégation ; `arrivals` et `committed_utc` décrivent le rejeu/traitement.

**Recalcul pendant AUDIT-01 :** chacun des 24 fichiers source est identique à sa copie dans `input/` ; pour chaque rang 0–23, le cumul indépendant des clés `(PULocationID,pickup_date,pickup_hour_of_day,is_valid_nyc_pu)` est identique au snapshot et aux compteurs JSON. Total 145 831 = 145 634 admissibles + 197 spéciaux ; 3 332 cellules de détail, zéro écart face à `batch_reference.parquet` ; 24 offsets numériques et 24 commits numériques, IDs 0–23. Avant arrêt : 42 350 au batch 11 ; après reprise : 48 484 au batch 12, dont 6 134 nouveaux. Ce contrôle des **deltas et cellules** va au-delà de l'égalité de sommes ; il ne prouve pas une identité individuelle de courses, absente de la source. Les 24 snapshots et l'export `data/streaming_replay/monitor_exports/step7D_20261215T143653Z_938c2ad4/` suffisent à animer un Streaming Monitor historique. Cette animation React ne sera **pas** une exécution Spark active. Le test de reprise est un arrêt contrôlé, pas une panne brutale, ni du streaming de taxis en direct, ni un test de cluster. Le warning Windows `taskkill: Access denied` dans l'environnement restreint est documenté en 7B.1 ; code natif 0 pour le run validé.

## 9. Contrat temporel transversal — priorité avant transformation multi-mois

Le brut TLC encode un timestamp sans indication d'instant UTC (`isAdjustedToUTC=false`). Le nettoyage fait `date_trunc('hour', tpep_pickup_datetime)` et extrait date/heure (`scripts/05_clean_yellow_taxi.py:153-154`) sans fixer `spark.sql.session.timeZone`; la grille ordonne et génère `pickup_hour` comme timestamp Spark (`scripts/07_build_hourly_demand.py:119-148`). **Contrôle PyArrow : les 195 672 lignes de grille ont `pickup_hour` exactement une heure avant `pickup_date + hour`**, y compris des lignes vérifiées au début, au 25 et au 31 octobre. Le rapport `docs/consolidation_step5.md` constate déjà ce décalage. Sa cause précise dans l'historique d'écriture n'est pas démontrée ; un correctif uniforme `+1 h` serait injustifié, surtout près d'un changement d'heure. Les features ML utilisent `pickup_hour` pour l'ordre des fenêtres, tandis que FastAPI lit `pickup_date`/`hour` et construit des chaînes civiles (`backend/app/services/parquet_service.py:71-72`), ce qui protège l'Overview actuel du décalage de la colonne timestamp. React affiche ces chaînes sans conversion automatique de navigateur ; le fuseau Windows du processus reste une source possible de comportement implicite si les scripts Spark ne le fixent pas. Le streaming utilise la date/heure civiles, avec `timestamp_ntz`, et a été validé sur le 1er octobre seulement.

**Convention à adopter prospectivement** : (1) conserver le pickup TLC comme **heure civile locale de New York sans fuseau** (`pickup_local_ntz`) ; (2) matérialiser `pickup_local_date` et une clé d'heure civile, utilisées pour demande et affichage ; (3) conserver séparément les timestamps techniques d'arrivée/commit en UTC ISO-8601 `Z` ; (4) n'inférer un instant UTC de pickup que si une règle documentée résout les heures ambiguës/inexistantes au changement d'heure. À l'automne, une heure civile peut être répétée ; au printemps, certaines heures peuvent manquer. Une grille de `jours × 24` ne représente pas automatiquement les deux occurrences d'une heure répétée ; décider si l'objectif est **compte par étiquette civile** (fusion explicite) ou compte par heure réelle (clé incluant offset/occurrence). Réécrire le contrat, tester les bords avec un mois concerné, fixer `spark.sql.session.timeZone` explicitement et vérifier le schéma de lecture PyArrow/API. Ne modifier aucun timestamp existant pendant cet audit.

## 10. FastAPI et React

FastAPI lit les agrégats sans Spark (`backend/app/services/parquet_service.py:33-68`), valide dates/borough/zone/heure dans `backend/app/api/routes.py:15-117`, expose 503 pour données manquantes/corrompues, et limite CORS aux deux origines Vite locales (`backend/app/main.py:9-22`). Les sept tests exécutés passent. Le cache `lru_cache(1)` matérialise 195 672 objets Python de demande et 45 499 prédictions ; `aggregate_demand` parcourt ensuite les lignes pour chaque combinaison non mise en cache (`backend/app/services/analytics_service.py:12-43`). Cette solution est raisonnable pour un mois et a l'avantage de ne pas lancer Spark ; elle doit être profilée après passage à trois mois. `forecast_series` parcourt les prédictions en mémoire à chaque requête (`:65-83`). Les 503 incluent le texte de certaines erreurs internes (`backend/app/main.py:20-22`) : acceptable en local, à normaliser avant exposition publique. Les tests ne couvrent pas encore sélection de run, corruptions de schéma, valeurs nulles extrêmes, invalidation de cache, futurs endpoints GraphX/Streaming ni concurrence.

React sépare `services/dashboardService.ts`, `hooks/useOverview.ts`, types et composants ; `AbortController` évite qu'une réponse périmée remplace un filtre récent. La carte MapLibre est chargée à la demande et la légende distingue zéro/missing. Les filtres date/borough/zone sont synchronisés dans Overview ; choisir une zone réinitialise le borough et vice versa, un choix UX cohérent mais à expliquer. Deux problèmes visuels demandés sont confirmés : `frontend/src/components/charts/DemandChart.tsx:5` arrondit `value/1000` et peut afficher plusieurs graduations « 0k » ; `frontend/src/components/maps/DemandMap.tsx:97` ne fait `flyTo` que pour une zone, pas pour le borough filtré. L'accessibilité clavier de la géométrie de carte n'est pas équivalente à celle des boutons de la liste ; garder cette voie alternative visible. Les états chargement/erreur existent ; vérifier le responsive réel sur appareils avant soutenance, non testé ici. `frontend/dist/assets/` contient notamment JS carte 1 093 966 o, JS principal 703 740 o, worker MapLibre 524 269 o, CSS carte 71 243 o et principal 32 935 o ; tailles **sur disque non compressées**, pas un benchmark réseau. `npm run lint` passe. Les futures pages devraient partager les mêmes filtres/période et contrats typés ; Demand Analytics lit la grille, Mobility Network les exports GraphX mensuels, AI Forecasting les prédictions et métriques par strate, Streaming Monitor l'export 7D étiqueté « animation historique ». Aucun endpoint/page correspondant n'est encore implémenté.

## 11. Performance, mémoire et reproductibilité

Le brut octobre occupe 75 037 842 o ; les quatre fichiers clean inscrits dans le manifeste GraphX totalisent ~140 Mio, la grille est indiquée dans le README à ~1,82 Mio et les prédictions ~0,37 Mio. Le budget disque reste raisonnable pour trois mois, mais la RAM n'est pas égale à la taille compressée. Les mesures observées : étape 4 RDD 120,46 s ; SQL 311,32 s dont 53,56 s de requêtes ; GraphX 6B 79,515 s ; streaming 7C 24 micro-batches, 103,424 s cumulés de traitements Spark, RSS Python+enfants échantillonné 658,54–830,67 Mio selon 7D. Ce RSS est ponctuel, pas un pic garanti. Les scripts 1–5 utilisent généralement `local[*]`, heap driver 2 Go, 8 partitions ; GraphX/Streaming utilisent `local[2]`, 2 Go et 4 partitions. Aucun benchmark trois mois, aucun test de pression mémoire ML multi-mois. Les meilleurs leviers identifiables sont exécution séquentielle, lecture des colonnes utiles, partitions mensuelles, un seul Spark et entraînement ML candidats l'un après l'autre ; revoir caches et shuffles après mesure, pas par intuition.

Environnement **vérifié aujourd'hui** : Python 3.11.9 fonctionnel sous `%TEMP%\smart-mobility-python311\python.exe`, PySpark 4.2.1, PyArrow 24.0.0, FastAPI 0.141.1, Java 17.0.12, Node 24.12.0, npm 11.6.2. `Get-Command python` pointe vers l'alias WindowsApps et non vers cet interpréteur ; `py.exe` existe, sans garantie de sélectionner le bon environnement. Scala 2.13.18 est attesté par le manifeste 6A/6C, **non réexécuté** aujourd'hui. `requirements.txt` et `backend/requirements.txt` ont des bornes, pas des versions verrouillées ; frontend possède `package-lock.json`. La racine n'est pas un dépôt Git dans cet environnement et n'a pas de `.gitignore` racine ; seuls `backend/.gitignore` et `frontend/.gitignore` sont présents. Aucun `LICENSE`/`NOTICE` trouvé. Le README décrit l'ordre d'exécution et avertit sur Python temporaire, mais un autre étudiant ne peut pas reproduire de façon sûre le même environnement/résultat en une commande. Ajouter ultérieurement un environnement Python stable, un lock ou contraintes de versions testées, un manifeste de sources, scripts PowerShell simples pour `uvicorn` et `npm run dev` et une documentation d'attributions TLC/cartes. Ne pas recopier les données/checkpoints lourds dans Git.

## 12. Anomalies et actions classées

Coût = estimation qualitative d'effort développeur, **pas durée mesurée**. Aucun P0 constaté sur l'octobre validé.

| ID / priorité | Fichier et lignes / preuve | Impact réel | Correction proposée | Coût ; risque de correction |
| --- | --- | --- | --- | --- |
| T01 **P1** | `scripts/05_clean_yellow_taxi.py:153-154`, `07_build_hourly_demand.py:119-148` ; 195 672/195 672 timestamps `pickup_hour` Arrow à −1 h de date+heure | Ambiguïté temporelle et risque d'erreur au changement d'heure en multi-mois | Contrat civil/UTC, session TZ explicite, test de transition ; migrer seulement dans un run neuf | Moyen ; changement de clés et comparabilité historique |
| D01 **P1** | `scripts/download_data.py:135-150,197-269` ; mois implicite et pas de manifeste SHA à l'acquisition | Source difficile à prouver/reproduire | Mois explicite, URL/headers/date/SHA/run manifest ; conserver raw immuable | Faible ; nouvelle signature de fichiers à documenter |
| R01 **P1** | `README.md:90-105`, `requirements.txt`, `backend/requirements.txt` ; Python utile en `%TEMP%`, alias WindowsApps, versions non figées | Reproduction fragile sur autre PC | Environnement stable, contraintes testées et commandes PowerShell documentées | Moyen ; incompatibilités de versions à tester |
| A01 **P1** | `backend/app/core/config.py:3-7`, `routes.py:15-16`, `frontend/src/pages/OverviewPage.tsx:13-14` ; chemins/dates octobre fixes | API/UI ne savent pas choisir août–octobre ni run validé | Manifeste/catalogue de runs validés + période issue des métadonnées, sélection contrôlée | Moyen ; éviter de mélanger artefacts incompatibles |
| M01 **P1** | `scripts/10_train_demand_mllib.py:123-172,289-315` ; protocole one-step et Test oct. déjà observé | Risque de présenter une performance future comme indépendante ou multi-horizon | Geler nouveau Test, mêmes cellules et horizon pour court/long/baselines, rapporter strates | Faible à moyen ; moins de données disponibles pour apprentissage |
| M02 **P1** | `data/processed/ml_predictions.parquet` ; MAE 45,992 et biais −20,896 pour y≥250 malgré R² global .9593 | Prévisions faibles sur pointes métier | Reporter erreurs par strate, essayer baseline/pondération seulement en expérience validée | Faible pour rapport ; moyen si nouvel entraînement, surajustement possible |
| B01 **P2** | `backend/app/services/parquet_service.py:42-58`, `analytics_service.py:12-43,65-83` ; tuples Python + scans filtrés | Latence/RAM potentielles à trois mois, non benchmarkées | Mesurer d'abord ; pousser filtres Arrow ou préagréger les requêtes chaudes si nécessaire | Moyen ; invalidation/cache à gérer |
| S01 **P2** | `scripts/08_rdd_analysis.py:90-172`, `09_spark_sql_analysis.py:39-47` ; plusieurs actions/collect bornés | Lectures et sérialisation répétées en multi-mois | Garder RDD démonstratif ; production SQL, limiter lectures/collect ; mesurer avant cache | Faible ; cache trop grand peut aggraver RAM |
| U01 **P2** | `frontend/src/components/charts/DemandChart.tsx:5` ; `Math.round(value/1000)+'k'` | Plusieurs graduations « 0k » | Format adaptatif unités entières/centaines/k | Faible ; tester valeurs petites/grandes |
| U02 **P2** | `frontend/src/components/maps/DemandMap.tsx:97` ; recentrage uniquement par zone | Filtre borough sans cadrage spatial | Bounds des géométries du borough + `fitBounds`, préserver sélection zone | Faible ; petites géométries/EWR à tester |
| R02 **P2** | Racine : `.gitignore`/LICENSE absents ; `frontend/dist`, `node_modules`, données/checkpoints présents | Dépôt GitHub énorme ou attributions insuffisantes si publication | `.gitignore` racine, licence/attributions, vérifier fichiers avant `git add` | Faible ; exclure par erreur des manifestes utiles |
| B02 **P2** | `backend/app/main.py:20-22` ; message `ValueError` injecté en 503 | Détail interne exposé si API publiée | Message public neutre et détail en log | Faible ; conserver diagnostics locaux |
| Q01 **P2** | `backend/tests/test_api.py` ; 7 tests réussis mais aucun run/versionnement/corruption/cache/concurrence | Régression possible sur futures pages et multi-mois | Tests de contrat pour manifests, périodes, erreurs et échantillons de reprise | Moyen ; fixtures à maintenir |
| H01 **P3** | `frontend/src/data/overview.fixture.ts` sans import observé ; anciens rapports conservés | Bruit documentaire ou confusion mineure | Archiver/clarifier au moment de la finalisation | Faible ; ne pas perdre l'historique |

## 13. Évaluation académique Bac+5, sans note arbitraire

| Critère | Appréciation fondée sur preuves | Ce qui rendrait la soutenance plus convaincante |
| --- | --- | --- |
| Complexité technique | Élevée : PySpark RDD/SQL, MLlib, Scala GraphX et Structured Streaming réellement exécutés | Expliquer les choix et limites plutôt qu'ajouter des technologies |
| Data Engineering | Solide sur octobre : conservation et grille contrôlées ; traçabilité d'acquisition incomplète | Manifeste source et contrat multi-mois/DST |
| Big Data | Bonne maîtrise des API et des périmètres ; tout en `local` | Présenter mesures, shuffles, budget 8 Go, ne pas revendiquer de scalabilité cluster |
| Rigueur ML | Correction causale et split chronologique convaincants ; baseline hebdo meilleure en Validation, forte erreur sur pointes | Test futur gelé, mêmes cellules, stratification, explicitation horizon |
| Architecture/code | Artefacts séparés, backend sans Spark, runs 6/7 versionnés ; chemins 1–5 fixes | Sélection validée des runs et contrat d'artefacts |
| Reproductibilité/tests | Sept tests API et lint passent ; Python temporaire et deps non figées | Environnement stable, tests de contrats et guide d'exécution |
| Visualisation/UX | Overview fonctionnel, types/hooks/services, carte et graphes ; quatre pages prévues | Pages lisant des exports réels, 0k et cadrage borough, accessibilité |
| Interprétation métier | Distinction zones spéciales/EWR et flux OD ; comparaisons batch/stream | Mettre en avant limites de prédiction haute demande et sens opérationnel |
| Documentation | Rapports détaillés et chiffres vérifiables ; certains anciens documents restent des instantanés | Index des rapports courants et provenance complète |

## 14. Décision détaillée avant 8A

1. **Acquisition de mois supplémentaires :** oui, **GO SOUS CONDITIONS** : mois explicitement demandés, sources officielles, données brutes séparées et immuables, URL/SHA/tailles enregistrés ; aucun entraînement ni réécriture d'octobre lors de 8A.
2. **Avant 8A :** D01 et plan de R01 minimal (interpréteur stable et commande reproductible). T01 doit être spécifié avant la transformation multi-mois, même si l'acquisition brute peut précéder sa correction.
3. **Peuvent attendre la finalisation :** U01/U02, B02, H01, accessibilité complémentaire, scripts de démarrage, attributions et tests des futures pages ; A01 doit être traité avant que l'API consomme plusieurs mois.
4. **Adaptabilité actuelle :** logique de nettoyage/agrégation réutilisable, mais chemins/dates fixes, génération `jours×24`, timezone implicite et sorties ML fixes exigent une adaptation explicite.
5. **Protocole ML :** Train/Validation chronologiques, Test futur gelé, comparaison court/long/baselines/GBT/RF sur cellules et horizon identiques, rolling one-step annoncé, strates de pointe et zones peu actives ; octobre déjà analysé.
6. **Sur 8 Go :** un seul Spark `local[2]` pour les nouvelles étapes, driver 2 Go comme base mesurée, traitement mois par mois puis union contrôlée, candidats ML séquentiels, projection de colonnes, pas de Pandas sur les trajets ; ajuster partitions/cache seulement après mesure.
7. **React + FastAPI :** adaptés si l'API lit des artefacts validés et versionnés et si les filtres/périodes deviennent pilotés par métadonnées ; ne pas démarrer Spark à la requête.
8. **Valeur académique réelle :** protocole ML hors octobre avec erreurs stratifiées, contrat temporel DST démontré, traçabilité des sources, page GraphX interprétable et Streaming Monitor étiqueté historique.
9. **Inutile ou trop ambitieux maintenant :** Kafka/Docker/cluster artificiels, nouveaux algorithmes de graphe sans question métier, pseudo temps réel dans React, tuning massif ML sur 8 Go, promesse de prévision multi-horizon sans protocole.

**Conclusion :** l'octobre 2026 et les runs GraphX/Streaming présentent des conservations solides. L'étape 8 doit commencer par provenance et temps, puis étendre les données et l'évaluation avec un nouveau Test. Aucun résultat historique n'a été modifié dans AUDIT-01.
