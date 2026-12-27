# Étape 8E — Évaluation finale des modèles figés

**Statut : évaluation terminée sans réentraînement.** Le protocole et la politique de clipping ont été figés avant la lecture du test. Le modèle sélectionné reste `jan_apr_LR`, choisi en 8D sur validation.

## Protocole et intégrité

Le manifeste figé est `data/processed/step8e_v1/protocol_frozen.json` (SHA-256 `9aeab8e5e2233991482eb687f7d9551dfbabe649eedc22bb4bb9130a364ab106`). Il enregistre les six empreintes, les variables, les périodes et les deux politiques de prédiction. Le manifeste d’évaluation `data/processed/step8e_v1/evaluation_manifest.json` référence les sorties et leurs SHA-256. Les six PipelineModel existants ont été chargés séquentiellement ; aucun `fit()` n’a été appelé. Spark 4.2.1, Java 17, `local[2]`, driver 2 Go, session UTC et timestamps civils NTZ.

Train court : 8–30 avril (145 176 cellules) ; train multi-mois : 8–31 janvier + 8–30 avril (296 664) ; validation : 8–19 juillet (75 744) ; test : 20–31 juillet (75 744). Les deux derniers splits utilisent les mêmes clés pour tous les modèles. Les métriques brutes de validation concordent avec 8D à 1e−6. Les Parquet finaux conservent `prediction` et `prediction_clipped=max(0,prediction)` ; la seconde est réservée à l’usage opérationnel. Les historiques 8C ne franchissent aucun mois manquant et utilisent les seules heures antérieures selon le scénario rolling one-step-ahead. Ce n’est pas une prévision autonome de plusieurs jours.

Le `VectorAssembler` sauvegardé du modèle retenu utilise les deux encodages `borough_ohe`/`service_ohe` et les 15 variables numériques figées (superficie, moyenne cumulative causale, calendrier et lags/moyennes historiques) ; sa liste `inputCols` concorde avec le manifeste. Les six pipelines à cinq étapes ont transformé les features 8C sans erreur de schéma. Chaque sortie a 75 744 clés zone/heure distinctes sur validation et test.

## Résultats bruts Train / Validation / Test

| Modèle | RMSE Train | RMSE Validation | RMSE Test | MAE Test | R² Test | Biais Test | Prédictions négatives Test |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| april_LR | 10,6016 | 11,5181 | 10,0131 | 3,7355 | 0,9632 | 0,7238 | 15856 |
| april_RF | 14,6966 | 13,3749 | 12,7845 | 4,0210 | 0,9400 | 0,8408 | 0 |
| april_GBT | 13,0431 | 13,2759 | 12,9498 | 4,2151 | 0,9384 | 0,8842 | 2 |
| jan_apr_LR | 11,5870 | 10,8791 | 10,0957 | 3,8801 | 0,9626 | 0,5507 | 12565 |
| jan_apr_RF | 14,6880 | 13,0429 | 12,9314 | 4,0459 | 0,9386 | 0,8645 | 0 |
| jan_apr_GBT | 12,8764 | 12,8131 | 12,5064 | 4,1644 | 0,9426 | 1,0146 | 289 |

Les métriques brutes complètes sont :

| Modèle | Split | n | MAE | RMSE | R² | Biais | Négatives brutes |
| --- | --- | ---: | ---: | ---: | ---: | ---: | ---: |
| april_LR | train | 145176 | 3,8845 | 10,6016 | 0,9681 | 0,0000 | 27750 (19,11 %) |
| april_LR | validation | 75744 | 4,0172 | 11,5181 | 0,9503 | -0,9500 | 16794 (22,17 %) |
| april_LR | test | 75744 | 3,7355 | 10,0131 | 0,9632 | 0,7238 | 15856 (20,93 %) |
| april_RF | train | 145176 | 4,2570 | 14,6966 | 0,9386 | 0,0132 | 0 (0,00 %) |
| april_RF | validation | 75744 | 4,0764 | 13,3749 | 0,9329 | -0,4885 | 0 (0,00 %) |
| april_RF | test | 75744 | 4,0210 | 12,7845 | 0,9400 | 0,8408 | 0 (0,00 %) |
| april_GBT | train | 145176 | 4,2237 | 13,0431 | 0,9517 | 0,0054 | 23 (0,02 %) |
| april_GBT | validation | 75744 | 4,2972 | 13,2759 | 0,9339 | -0,4677 | 1 (0,00 %) |
| april_GBT | test | 75744 | 4,2151 | 12,9498 | 0,9384 | 0,8842 | 2 (0,00 %) |
| jan_apr_LR | train | 296664 | 4,2808 | 11,5870 | 0,9593 | 0,0000 | 52534 (17,71 %) |
| jan_apr_LR | validation | 75744 | 4,0404 | 10,8791 | 0,9556 | -0,6913 | 15871 (20,95 %) |
| jan_apr_LR | test | 75744 | 3,8801 | 10,0957 | 0,9626 | 0,5507 | 12565 (16,59 %) |
| jan_apr_RF | train | 296664 | 4,3511 | 14,6880 | 0,9347 | -0,0001 | 0 (0,00 %) |
| jan_apr_RF | validation | 75744 | 4,0142 | 13,0429 | 0,9362 | -0,2538 | 0 (0,00 %) |
| jan_apr_RF | test | 75744 | 4,0459 | 12,9314 | 0,9386 | 0,8645 | 0 (0,00 %) |
| jan_apr_GBT | train | 296664 | 4,3000 | 12,8764 | 0,9498 | -0,0055 | 1279 (0,43 %) |
| jan_apr_GBT | validation | 75744 | 4,1819 | 12,8131 | 0,9384 | -0,1165 | 610 (0,81 %) |
| jan_apr_GBT | test | 75744 | 4,1644 | 12,5064 | 0,9426 | 1,0146 | 289 (0,38 %) |

## Métriques avec prédictions corrigées à zéro

| Modèle | RMSE Train corrigé | RMSE Validation corrigé | MAE Test corrigée | RMSE Test corrigé | R² Test corrigé | Biais Test corrigé | Négatives brutes Test |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| april_LR | 10,5938 | 11,5102 | 3,6428 | 10,0068 | 0,9632 | 0,8166 | 15856 (20,93 %) |
| april_RF | 14,6966 | 13,3749 | 4,0210 | 12,7845 | 0,9400 | 0,8408 | 0 (0,00 %) |
| april_GBT | 13,0430 | 13,2758 | 4,2150 | 12,9498 | 0,9384 | 0,8842 | 2 (0,00 %) |
| jan_apr_LR | 11,5685 | 10,8580 | 3,7623 | 10,0824 | 0,9627 | 0,6685 | 12565 (16,59 %) |
| jan_apr_RF | 14,6880 | 13,0429 | 4,0459 | 12,9314 | 0,9386 | 0,8645 | 0 (0,00 %) |
| jan_apr_GBT | 12,8743 | 12,8131 | 4,1640 | 12,5064 | 0,9426 | 1,0150 | 289 (0,38 %) |

| Baseline | MAE Test | RMSE Test | R² Test | Biais Test |
| --- | ---: | ---: | ---: | ---: |
| lag24 | 5,6944 | 19,5932 | 0,8591 | -0,0038 |
| lag168 | 4,0911 | 11,9516 | 0,9476 | 0,4895 |

Le test est présenté pour caractériser la généralisation du choix figé. `april_LR` obtient un RMSE test légèrement inférieur à celui de `jan_apr_LR` (10,0131 contre 10,0957) ; **le choix n’est pas révisé**, car il a été gelé sur validation. Le modèle figé réduit le RMSE test de 1,8559 (15,53 %) face à lag168 et de 9,4974 (48,47 %) face à lag24. Les résultats historiques d’octobre concernent une autre période et ne sont pas comparés comme un même test.

## Modèle retenu : prédictions brutes et corrigées

Sur le test, **75744** observations : brut MAE **3,8801**, RMSE **10,0957**, R² **0,9626**, biais **0,5507** ; corrigé MAE **3,7623**, RMSE **10,0824**, R² **0,9627**, biais **0,6685**. **12565** prédictions brutes sont négatives (16,59 %). Le clipping améliore ici le RMSE de 0,0133 et la MAE de 0,1178. Les deux séries restent exportées.

## Généralisation et diagnostic

Pour `jan_apr_LR`, RMSE Train 11,5870, Validation 10,8791, Test 10,0957. L’écart Test − Train est -1,4913 (-12,8702 %) ; Test − Validation -0,7834 (-7,2010 %). En MAE, Test − Train -0,4007 (-9,3607 %) ; Test − Validation -0,1603. Le R² Test − Train vaut 0,0032. Les écarts de tous les modèles sont dans `metrics.json`.

Le test de juillet est meilleur que le train sur ce périmètre pour le modèle choisi ; cela ne prouve pas une absence universelle d’overfitting. Des différences de distribution entre janvier/avril et juillet, la proportion de zéros, la variance de la demande et les pointes peuvent modifier RMSE et R². Des scores Train faibles et Test faibles peuvent aussi traduire un underfitting ; un écart positif élevé Test − Train serait compatible avec overfitting ou changement temporel. Le diagnostic exige les résidus et les segments, pas R² seul.

## Résidus du modèle sélectionné sur le test

Les tableaux complets dans `data/processed/step8e_v1/segments/` incluent systématiquement `n`, MAE, RMSE, biais, sous-estimations et prédictions négatives par Borough, zone TLC, heure, jour ISO, semaine/week-end, heures de pointe, zéro et niveau de demande. **Manhattan** : n=19872, MAE 10,3734, biais 1,4707. **Demande nulle** : n=37228, MAE 0,8637. **Demande ≥250** : n=865, MAE 39,5346, biais -13,1777 ; 540 sous-estimations. Le biais global positif (0,5507) masque donc une sous-estimation des fortes demandes.

### Borough

| Segment | n | MAE | RMSE | Biais | Sous-estimations |
| --- | ---: | ---: | ---: | ---: | ---: |
| Staten Island | 5760 | 0,6485 | 0,8400 | 0,1067 | 2037 |
| Manhattan | 19872 | 10,3734 | 17,8411 | 1,4707 | 8402 |
| Brooklyn | 17568 | 1,5991 | 2,6573 | 0,3111 | 6910 |
| EWR | 288 | 1,0564 | 1,3685 | 0,1137 | 129 |
| Queens | 19872 | 2,2009 | 7,9091 | 0,2352 | 7833 |
| Bronx | 12384 | 0,9599 | 1,3626 | 0,1370 | 4860 |

### Jours ouvrables, week-ends et heures de pointe

| Segment | n | MAE | RMSE | Biais | Sous-estimations |
| --- | ---: | ---: | ---: | ---: | ---: |
| weekday | 63120 | 3,7376 | 9,9326 | 0,6414 | 22685 |
| weekend | 12624 | 4,5929 | 10,8744 | 0,0969 | 7486 |

| Segment | n | MAE | RMSE | Biais | Sous-estimations |
| --- | ---: | ---: | ---: | ---: | ---: |
| off_peak | 53652 | 3,6604 | 9,7334 | 0,5836 | 22453 |
| peak | 22092 | 4,4138 | 10,9256 | 0,4707 | 7718 |

### Niveaux de demande

| Segment | n | MAE | RMSE | Biais | Sous-estimations |
| --- | ---: | ---: | ---: | ---: | ---: |
| 1_99 | 33564 | 4,1654 | 7,8857 | 0,7356 | 17359 |
| 250_plus | 865 | 39,5346 | 50,9377 | -13,1777 | 540 |
| 100_249 | 4087 | 21,4665 | 28,5426 | 2,5181 | 1992 |
| zero | 37228 | 0,8637 | 1,2586 | 0,4869 | 10280 |

### Jour de semaine ISO

| Segment | n | MAE | RMSE | Biais | Sous-estimations |
| --- | ---: | ---: | ---: | ---: | ---: |
| 1 | 12624 | 4,1134 | 10,9294 | 0,6797 | 3641 |
| 2 | 12624 | 3,5385 | 10,0957 | 0,0401 | 5982 |
| 3 | 12624 | 3,5780 | 9,4636 | 0,8701 | 4167 |
| 4 | 12624 | 3,9251 | 10,1026 | 0,9575 | 3517 |
| 5 | 12624 | 3,5328 | 8,9605 | 0,6596 | 5378 |
| 6 | 6312 | 4,2344 | 10,3492 | 0,7974 | 2658 |
| 7 | 6312 | 4,9514 | 11,3754 | -0,6036 | 4828 |

### Zones TLC et heures avec les MAE les plus élevées

| Segment | n | MAE | RMSE | Biais | Sous-estimations |
| --- | ---: | ---: | ---: | ---: | ---: |
| 132 | 288 | 33,8951 | 45,9595 | -0,7579 | 163 |
| 138 | 288 | 30,5587 | 43,5071 | 0,0608 | 154 |
| 161 | 288 | 29,2086 | 42,7314 | -0,1907 | 143 |
| 237 | 288 | 26,5787 | 36,3936 | 4,7224 | 126 |
| 186 | 288 | 25,9022 | 36,4041 | 0,7829 | 145 |

| Segment | n | MAE | RMSE | Biais | Sous-estimations |
| --- | ---: | ---: | ---: | ---: | ---: |
| 23 | 3156 | 5,6551 | 14,9422 | 2,1357 | 983 |
| 19 | 3156 | 5,4674 | 13,9773 | 2,9910 | 1212 |
| 20 | 3156 | 5,1379 | 14,6788 | -0,2927 | 1478 |
| 17 | 3156 | 5,0512 | 13,5793 | -1,0386 | 1296 |
| 22 | 3156 | 5,0148 | 13,0254 | 1,6528 | 1242 |

Les heures de pointe sont fixées ici à 07–09 et 16–19 heures civiles. Les graphiques SVG dans `data/processed/step8e_v1/charts/` montrent Train/Validation/Test, modèles sur test, réel/prédit (échantillon déterministe), résidus, erreur par heure et Borough, évolution temporelle, pointes et niveaux de demande. Le graphique des résidus limite son axe aux classes −100 à 100 ; les tableaux conservent toutes les classes.

### Figures

![RMSE Train Validation Test](../data/processed/step8e_v1/charts/train_validation_test.svg)

![RMSE des modèles sur le test](../data/processed/step8e_v1/charts/modeles_test_rmse.svg)

![Réel versus prédit](../data/processed/step8e_v1/charts/reel_versus_prediction.svg)

![Distribution des résidus](../data/processed/step8e_v1/charts/distribution_residus.svg)

![Erreur par heure](../data/processed/step8e_v1/charts/erreur_par_heure.svg)

![Erreur par Borough](../data/processed/step8e_v1/charts/erreur_par_borough.svg)

![Évolution temporelle](../data/processed/step8e_v1/charts/evolution_temporelle.svg)

![Pics de demande](../data/processed/step8e_v1/charts/pics_demande.svg)

## Temps, stockage et limites

| Modèle | Train : inférence + écriture (s) | Validation (s) | Test (s) |
| --- | ---: | ---: | ---: |
| april_LR | 3,9400 | 1,3200 | 1,2300 |
| april_RF | 2,3400 | 1,4800 | 1,4700 |
| april_GBT | 1,6400 | 1,2800 | 1,2000 |
| jan_apr_LR | 2,1600 | 1,1100 | 1,1700 |
| jan_apr_RF | 3,1300 | 1,4200 | 1,3000 |
| jan_apr_GBT | 2,4300 | 1,1900 | 1,1200 |

Le champ `seconds_inference_write` du tableau de résultats mesure le calcul Spark déclenché par l’écriture Parquet, y compris matérialisation et I/O ; il ne représente pas un temps CPU d’inférence pur. Les métriques sont recalculées depuis les Parquet publiés. Les fichiers `predictions/<modèle>/<split>/` contiennent les deux colonnes de prédiction et les clés temporelles. `api_summary.json` indique le pipeline et le champ non négatif à consommer lors de l’étape 9 ; aucune API ni interface n’a été modifiée.

Quatre mois non consécutifs ne couvrent pas l’année. Les moyennes et lags sont réinitialisés par mois ; octobre a été évalué historiquement sur une autre période. Les scores du test ne doivent pas être extrapolés sans réserve à toutes les saisons ou à une prévision autonome de plusieurs jours.

## Commandes exécutées

Le protocole a été figé par `powershell -NoProfile -ExecutionPolicy Bypass -File scripts/step8e_freeze_protocol.ps1` avant l’évaluation. Les commandes de calcul réellement exécutées, depuis la racine du projet, sont :

```powershell
java -Xmx2g --class-path ".venv\Lib\site-packages\pyspark\jars\*" scripts/Step8eEvaluate.java data/processed/demand_features_2026_seasons_v1.parquet data/processed/step8d_colab_v1/pipelines data/processed/step8e_v1
java -Xmx2g --class-path ".venv\Lib\site-packages\pyspark\jars\*" scripts/Step8eSegments.java data/processed/step8e_v1/predictions/jan_apr_LR/test data/processed/step8e_v1/segments
node scripts/step8e_finalize.js
```

Le script PySpark équivalent est `scripts/step8e_evaluate_models.py`. Pour ses tests ciblés depuis un terminal Python normal :

```powershell
.\.venv\Scripts\python.exe -B -m unittest discover -s scripts -p test_step8e_evaluate_models.py -v
```

Ces calculs sont déjà terminés dans ce dossier versionné ; les scripts de production refusent d’écraser les sorties existantes. Aucun modèle n’a été réentraîné.
