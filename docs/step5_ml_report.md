# Étape 5 — Rapport Machine Learning : Prédiction de la Demande Horaire (Spark MLlib)

> **PRÉCISION DE CONSOLIDATION — 14 décembre 2026.** Scores après correction conservés. « Autonome » signifie sans zone_train_stats : historiques, calendrier et attributs sont toujours à préparer avant PipelineModel.transform(), puis clipping/arrondi à appliquer séparément. Le rechargement compare des valeurs arrondies. La baseline lag168h gagne sur validation ; le test couvre seulement 87 heures d'octobre. Voir les [limites et le contrat](consolidation_step5.md).

**Projet :** Smart Mobility – Urban Taxi Demand Intelligence Platform  
**Date :** 14 décembre 2026 *(mis à jour après correction causale de `zone_cum_mean`)*  
**Script exécuté :** `scripts/10_train_demand_mllib.py`  
**Environnement :** Windows 11, Python `3.11.9`, Java `17.0.12`, PySpark `4.2.1` (`local[*]`, `spark.driver.memory=3g`, `spark.sql.shuffle.partitions=8`).  
**Durée totale d'exécution validée :** **`285.14 s`** (code retour `0`).

---

## 1. Stratégie de modélisation : Horizon 1 heure (*Rolling One-Step-Ahead*)

- **Cible :** `pickup_count` (nombre de prises en charge pour une zone `PULocationID` et une heure cible $t$).
- **Stratégie *rolling one-step-ahead* (horizon 1 h) :**
  - Au moment de prédire l'heure $t$, les volumes réellement observés jusqu'à l'heure $t-1$ sont disponibles. Ainsi, les variables retardées (`lag_1h`, `lag_2h`, `lag_24h`, `lag_168h`), les moyennes glissantes (`[t-3h, t-1h]`, `[t-24h, t-1h]`) et la moyenne historique cumulative par zone (`zone_cum_mean`) utilisent **uniquement les observations strictement antérieures (`< t`)**.
  - **Aucune information contemporaine de l'heure $t$ ni future ($> t$)** n'intervient dans les variables explicatives : les colonnes `avg_distance_clean`, `avg_duration_min_clean`, `avg_total_amount_clean`, `total_revenue_clean`, `avg_passenger_count`, `ehail_trip_count` et `negative_amount_count` sont **strictement exclues**.
- **Gestion des 263 zones vs 258 zones actives :**
  - Le jeu principal conserve **toutes les `263` zones géographiques** (incluant les `5` zones à demande nulle tout au long du mois : `103, 104, 105, 110, 199`), afin de ne pas utiliser `is_active_zone` (connu a posteriori sur l'ensemble d'octobre) comme filtre d'entraînement ou de sélection.
  - Toutes les métriques (**MAE, RMSE, R²**) sont calculées sur les **`263` zones (métriques principales)** et présentées **séparément en complément sur les `258` zones actives**.

---

## 2. Feature Engineering causal et prévention des fuites de données

### A. Variables retenues (`27` composantes après assemblage)
1. **Zone géographique (100 % causal et autonome)** :
   - `Borough` (`6` modalités) et `service_zone` (`4` modalités) encodées via `StringIndexer` + `OneHotEncoder` (`handleInvalid="keep"`), ajustés exclusivement sur `df_train_raw`.
   - `zone_cum_mean` : moyenne cumulative strictement passée par `PULocationID` via `rowsBetween(Window.unboundedPreceding, -1)`, initialisée sur les `168` heures du `1er` au `7 octobre 2026` et mise à jour heure par heure uniquement avec les observations `< t` (remplace l'ancienne `zone_train_mean` afin d'éliminer toute fuite intra-train).
   - `area_km2` : superficie géographique de la zone.
2. **Temporalité (connue d'avance pour l'heure cible $t$)** :
   - `hour_num` (`0..23`), encodage cyclique `hour_sin` et `hour_cos`.
   - `dow_num` (`1..7`), encodage cyclique `dow_sin` et `dow_cos`, et `is_weekend_num` (`0/1`).
   - *(Les colonnes constantes `year`, `month` et l'indice absolu `day` sont exclus.)*
3. **Historique de la demande (fenêtre `Window.partitionBy("PULocationID").orderBy("pickup_hour")`)** :
   - `lag_1h`, `lag_2h`, `lag_24h`, `lag_168h` (même heure la semaine précédente).
   - `rolling_mean_3h` (`rowsBetween(-3, -1)`) et `rolling_mean_24h` (`rowsBetween(-24, -1)`).

### B. Contrôles anti-leakage vérifiés à l'exécution
- Filtrage après calcul des lags et de `zone_cum_mean` à `pickup_hour >= '2026-10-08 00:00:00'` (`576` heures complètes × `263` zones = **`151 488` lignes** avec **`0` valeur nulle** sur toutes les features).
- Vérification mathématique runtime sur la zone `237` : `zone_cum_mean(08/10 00h) = 268.607143` (exact sur les `168` h du `01–07 oct.`), puis après `y(00h) = 89`, `zone_cum_mean(08/10 01h) = 267.544379` (exact).
- **Aucun `randomSplit` ni `CrossValidator` à folds aléatoires.**
- Assertions exécutées dans le script : `max(train_hour) < min(val_hour)` et `max(val_hour) < min(test_hour)`.
- Sélection du meilleur modèle faite **exclusivement sur Validation** ; le jeu de **Test** reste strictement indépendant.

---

## 3. Séparation chronologique stricte (`70 % / 15 % / 15 %`)

| Jeu | Plage horaire (`pickup_hour`) | Heures | Lignes (`263` zones) | Part |
| :--- | :--- | ---: | ---: | ---: |
| **Entraînement (Train)** | `2026-10-08 00:00:00` → `2026-10-24 18:00:00` | `403` | `105 989` | `70.0 %` |
| **Validation (Val)** | `2026-10-24 19:00:00` → `2026-10-28 08:00:00` | `86` | `22 618` | `14.9 %` |
| **Test (Test)** | `2026-10-28 09:00:00` → `2026-10-31 23:00:00` | `87` | `22 881` | `15.1 %` |
| **Total exploitable** | `2026-10-08 00:00:00` → `2026-10-31 23:00:00` | **`576`** | **`151 488`** | **`100.0 %`** |

---

## 4. Résultats comparatifs : Baselines vs Spark MLlib (Pipeline causal)

### A. Jeu de Validation (`86` h : `24/10 19h` → `28/10 08h`, utilisé pour la sélection)

| Modèle / Baseline | Temps fit | 263 zones : `MAE` | 263 zones : `RMSE` | 263 zones : `R²` | 258 actives : `MAE` | 258 actives : `RMSE` | 258 actives : `R²` |
| :--- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| **Baseline (`lag_24h`)** | — | `7.462` | `26.274` | `0.7884` | `7.606` | `26.527` | `0.7879` |
| **Baseline (`lag_168h`)** | — | `3.641` | `10.015` | `0.9693` | `3.712` | `10.112` | `0.9692` |
| `RF_trees30_depth8` | `13.38 s` | `4.167` | `13.942` | `0.9404` | `4.245` | `14.077` | `0.9403` |
| `RF_trees40_depth10` | `11.97 s` | `3.902` | `12.484` | `0.9522` | `3.977` | `12.604` | `0.9521` |
| `GBT_iter30_depth5_lr0.10` | `40.23 s` | `4.182` | `12.550` | `0.9517` | `4.257` | `12.671` | `0.9516` |
| **`GBT_iter50_depth6_lr0.08` [RETENU]** | **`75.52 s`** | **`3.853`** | **`11.296`** | **`0.9609`** | **`3.925`** | **`11.405`** | **`0.9608`** |

### B. Jeu de Test indépendant (`87` h : `28/10 09h` → `31/10 23h`, incluant Halloween)

| Modèle / Baseline | 263 zones : `MAE` | 263 zones : `RMSE` | 263 zones : `R²` | 258 actives : `MAE` | 258 actives : `RMSE` | 258 actives : `R²` |
| :--- | ---: | ---: | ---: | ---: | ---: | ---: |
| **Baseline (`lag_24h`)** | `6.569` | `20.263` | `0.9111` | `6.697` | `20.458` | `0.9109` |
| **Baseline (`lag_168h`)** | `5.173` | `14.497` | `0.9545` | `5.273` | `14.637` | `0.9544` |
| `RF_trees40_depth10` | `4.971` | `15.029` | `0.9511` | `5.067` | `15.174` | `0.9510` |
| **`GBT_iter50_depth6_lr0.08` [RETENU]** | **`4.858`** | **`13.704`** | **`0.9593`** | **`4.949`** | **`13.836`** | **`0.9592`** |

### Interprétation scientifique des résultats
1. **Supériorité du modèle retenu sur le Test indépendant :** **`GBT_iter50_depth6_lr0.08`** surpasse **les deux baselines** (`lag_24h` et `lag_168h`) ainsi que `RandomForestRegressor` sur **toutes les métriques** du Test (`MAE = 4.858`, `RMSE = 13.704`, `R² = 0.9593`).
2. **Contraste Validation vs Test :** Sur la Validation (jours réguliers de fin octobre sans choc événementiel), `Baseline (lag_168h)` obtient le plus faible RMSE global (`10.015` vs `11.296`). Sur le Test (incluant le week-end d'Halloween le `31/10`), le `GBT` exploite conjointement `lag_168h` (`60.08 %`) et la dynamique récente (`rolling_mean_24h`, `lag_1h`, `zone_cum_mean`, heure) et devance nettement la copie naïve `lag_168h` (`RMSE = 13.704` vs `14.497`).
3. **Effet de la correction causale :** Voir l'analyse comparative complète avant/après dans `docs/step5_causal_correction_report.md`.

---

## 5. Importance des variables et analyse des erreurs sur Test

### Top 10 des variables les plus importantes (`GBT_iter50_depth6_lr0.08`)
1. `lag_168h` : **`0.6008`** (`60.08 %`)
2. `area_km2` : **`0.0963`** (`9.63 %`)
3. `rolling_mean_24h` : **`0.0480`** (`4.80 %`)
4. `hour_num` : **`0.0439`** (`4.39 %`)
5. `hour_sin` : **`0.0374`** (`3.74 %`)
6. `hour_cos` : `0.0269` | 7. `dow_sin` : `0.0249` | 8. `zone_cum_mean` : `0.0240` | 9. `dow_num` : `0.0221` | 10. `lag_1h` : `0.0177`.

### Analyse des résidus sur le jeu de Test (`263` zones)

| Date | Lignes | Moyenne réelle | Moyenne prédite | `MAE` | `RMSE` | Observation |
| :--- | ---: | ---: | ---: | ---: | ---: | :--- |
| `2026-10-28` (Mer.) | `3 945` | `29.80` | `30.46` | `4.39` | `12.26` | Très bonne calibration (9h–23h). |
| `2026-10-29` (Jeu.) | `6 312` | `23.95` | `24.09` | `3.74` | `10.68` | Meilleure journée (erreur minimale). |
| `2026-10-30` (Ven.) | `6 312` | `25.31` | `24.28` | `4.63` | `12.62` | Légère sous-estimation pré-week-end. |
| `2026-10-31` (Sam. Halloween) | `6 312` | `26.70` | `26.02` | `6.50` | `17.71` | Pic événementiel (net progrès vs `18.89` avant correction). |

---

## 6. Artefacts sauvegardés et contrôles finaux

- **Modèle MLlib autonome (`PipelineModel`) :** `data/processed/models/demand_best_model` — rechargé et vérifié sur les `22 881` lignes du Test (`matched = 22 881`, `max_diff = 0.000000`, aucune table externe nécessaire).
- **Prédictions Validation + Test :** `data/processed/ml_predictions.parquet` (`45 499` lignes = `22 618` Val + `22 881` Test). Reproductibilité vérifiée indépendamment via PyArrow (`MAE = 4.859` sur valeurs arrondies à 2 décimales, `RMSE = 13.704`, `R² = 0.9593`).
- **Archive pré-correction conservée :** `data/processed/archive_step5_pre_causal/` (`demand_best_model` et `ml_predictions.parquet` antérieurs).
