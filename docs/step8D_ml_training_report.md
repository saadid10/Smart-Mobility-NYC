# Étape 8D — Validation de l'entraînement Spark MLlib sur Colab

**Statut : 8D validée pour la sélection sur validation.** Aucun entraînement nouveau ni aucune évaluation du test final n'a été lancé pendant cette intégration. Le test du 20–31 juillet reste réservé à 8E.

## Sources et intégrité

- Originaux conservés dans `artifacts/step8d_colab/` : ZIP de résultats (**4 113 337 octets**, SHA-256 `cf51c3fe026a52e9539c07d6ddf8a00e92afbd83cc2b4dd569e584acd2865447`) et notebook exécuté (SHA-256 `82ff0e5d055f3dd51b38b5ffa0e9f62fa5c957ab82a0b762c3d45b613fae74a1`).
- Le manifeste Colab référence le bundle d'entrée SHA-256 `08fee1002cbfe1b09c91d668ecae77de9586d406d939646f75a0b726bc812aa1` et le manifeste 8C SHA-256 `3457a6625b04eee8dc24b0791ba0890f373fe46578474670aae7aae8e2f06426` ; ces deux empreintes correspondent aux fichiers locaux.
- Extraction versionnée : `data/processed/step8d_colab_v1/`. Le [manifeste d'import](../data/processed/step8d_colab_v1/import_manifest.json) enregistre les empreintes des originaux, des six checkpoints ZIP et des 314 fichiers extraits. Les six checkpoints ont été lus intégralement sans erreur ZIP. Chacun contient cinq étapes de PipelineModel, deux parts Parquet de prédictions, son `record.json` et ses paramètres. Le pipeline sélectionné est `data/processed/step8d_colab_v1/pipelines/jan_apr_LR/PipelineModel` ; aucun modèle historique n'a été écrasé.
- Le notebook Colab exécuté a été copié dans `notebooks/08D_MLlib_Multimonth_Training_Colab.ipynb`. Il contient la correction JSON `{k.name: str(v) for k, v in model.stages[-1].extractParamMap().items()}`. Les cellules exécutées n'ont pas de sortie d'erreur conservée ; trois cellules ajoutées servent à retrouver, télécharger et afficher le rapport.

## Périmètre expérimental et absence de fuite de test constatée

Train court : avril 8–30 (145 176 cellules). Train multi-mois : janvier 8–31 et avril 8–30 (296 664). Validation commune : juillet 8–19 (75 744). Les six fichiers de prédictions contiennent chacun **75 744 clés zone/heure uniques**, uniquement du 8 juillet 00h au 19 juillet 23h, et les six ensembles de clés sont identiques. Le code du notebook ne construit aucun DataFrame de test et ne calcule aucun score sur le 20–31 juillet. Son manifeste indique `no_test_evaluation=true` et sélectionne `jan_apr_LR` par RMSE validation, puis MAE, puis biais absolu. Ces contrôles portent sur les artefacts transmis ; ils ne peuvent pas prouver l'absence de tout usage externe antérieur du test. Cette condition doit être reconfirmée avant 8E.

Le notebook ajuste chaque `Pipeline` complet par `pipeline(kind).fit(train)` sur le train correspondant. Les deux `StringIndexer`, le `OneHotEncoder` et l'estimateur sont donc appris sans validation ni test. Les lags proviennent du dataset causal 8C ; aucun split aléatoire, encodage global ni réentraînement local n'a été constaté.

## Résultats de validation vérifiés indépendamment

Les métriques des six modèles ont été recalculées **depuis les Parquet de prédictions exportés**, avec Spark 4.2.1 sous Windows : MAE, RMSE, R² (`1 − SSE/SST`) et biais `prédiction − réel`. Elles concordent avec les JSON Colab. Les deux baselines ont été recalculées depuis les features 8C sur le même intervalle.

| Candidat | Train | MAE | RMSE | R² | Biais | `fit_seconds` exporté |
| --- | --- | ---: | ---: | ---: | ---: | ---: |
| **jan_apr_LR** | Janvier + avril | **4,0404** | **10,8791** | **0,9556** | −0,6913 | 12,78 |
| april_LR | Avril | 4,0172 | 11,5181 | 0,9503 | −0,9500 | 11,86 |
| jan_apr_GBT | Janvier + avril | 4,1819 | 12,8131 | 0,9384 | −0,1165 | 34,00 |
| jan_apr_RF | Janvier + avril | **4,0142** | 13,0429 | 0,9362 | −0,2538 | 29,22 |
| april_GBT | Avril | 4,2972 | 13,2759 | 0,9339 | −0,4677 | 37,08 |
| april_RF | Avril | 4,0764 | 13,3749 | 0,9329 | −0,4885 | 31,73 |
| lag168 | Sans fit | 5,0882 | 16,1444 | 0,9023 | −2,3872 | — |
| lag24 | Sans fit | 5,6641 | 18,9272 | 0,8657 | −0,2445 | — |

`jan_apr_RF` a la plus faible MAE (4,0142) ; `jan_apr_LR` est retenu selon le **critère RMSE annoncé avant les expériences**, et non selon R² seul. Les scores sont ceux de juillet ; les anciens résultats d'octobre portent sur un autre test et ne sont pas directement comparables.

### Effet observé de janvier + avril contre avril seul

| Famille | Baisse RMSE | Baisse MAE | Gain R² |
| --- | ---: | ---: | ---: |
| LR | 0,6389 (5,55 %) | **−0,0232** (MAE légèrement plus élevée de 0,58 %) | +0,00537 |
| RF | 0,3320 (2,48 %) | 0,0622 (1,53 %) | +0,00329 |
| GBT | 0,4627 (3,49 %) | 0,1152 (2,68 %) | +0,00453 |

Le modèle retenu réduit le RMSE de **5,2653 (32,61 %)** face à lag168 et de **8,0481 (42,52 %)** face à lag24. Sa MAE baisse respectivement de **1,0478 (20,59 %)** et **1,6238 (28,67 %)**. Ses gains de R² sont +0,05335 et +0,08994.

## Interprétation et limites

**Observation :** la régression linéaire a le meilleur RMSE de validation ; ajouter janvier à avril améliore le RMSE des trois familles, mais détériore légèrement la MAE de LR. **Hypothèses à tester :** les lags et moyennes causales peuvent déjà porter un signal fort et relativement régulier ; la régression pénalisée peut généraliser plus simplement au juillet observé, tandis que RF/GBT, avec les profondeurs et budgets fixés, peuvent moins bien extrapoler certains volumes ou pics. Ces mécanismes ne sont pas démontrés par le seul classement. Un mois par saison ne permet pas d'inférer une saisonnalité annuelle complète. Les variables mois/saison n'étaient pas dans le modèle principal, car juillet/été étaient absents des trains.

Le champ `fit_seconds` **n'est pas un temps d'entraînement pur**. Dans le notebook exécuté, le chronomètre démarre avant `pipeline.fit(train)` et s'arrête après la sauvegarde du PipelineModel, l'inférence de validation, le calcul des métriques et l'écriture des prédictions Parquet. Il exclut la compression du checkpoint ZIP qui suit. Ces durées sont indicatives du bloc de validation et sauvegarde par candidat, pas une comparaison isolée des algorithmes.

Le score de validation ne prouve ni l'absence ni la présence d'overfitting. Le rechargement Windows du pipeline retenu a réussi sur **une** observation de validation avec Spark 4.2.1 et Java 17 (`WINDOWS_RELOAD_OK`, 5 étapes, prédiction finie). Cette prédiction était négative (−0,9217) : le modèle linéaire n'impose pas la non-négativité ; une politique de clipping devra être fixée avant l'évaluation 8E, sans l'ajuster sur le test.

## Préparation de 8E, sans ouvrir le test

Avant 8E, figer le modèle, le prétraitement, la politique de prédictions négatives et les métriques. Calculer ensuite des scores Train, Validation et Test sur les mêmes définitions de variables, ainsi que les écarts de généralisation (Test − Train et Test − Validation pour MAE/RMSE, et différences de R²). Examiner les résidus par zone/Borough, heure, niveau de demande (dont ≥250), valeurs nulles ou négatives prédites, biais, quantiles et pics. Les prédictions Train ne sont pas dans l'export 8D ; les produire en 8E par simple inférence du modèle figé, sans nouvel entraînement. Ne consulter le test réservé qu'après cette décision.

## Commandes exécutées ou préparées

Extraction : `powershell -NoProfile -ExecutionPolicy Bypass -File scripts/step8d_import_colab_results.ps1` (exécutée une fois ; destination non écrasable). Recalcul indépendant : `scripts/Step8dVerifyPredictions.java` et `scripts/Step8dVerifyBaselines.java`, lancés avec les JAR Spark 4.2.1 de `.venv`. Rechargement : `scripts/Step8dVerifyReload.java` sur une observation de validation. Les commandes exactes figurent dans le guide 8D. Aucun fit ni score de test n'a été produit localement.
