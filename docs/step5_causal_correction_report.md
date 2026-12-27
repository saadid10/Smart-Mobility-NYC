# Étape 5 — Rapport de Correction Causale (`zone_train_mean` → `zone_cum_mean`)

> **PRÉCISION DE CONSOLIDATION — 14 décembre 2026.** Correction présente dans le code et le modèle. La suppression de zone_train_stats ne supprime pas la préparation historique hors PipelineModel. Le contrôle max_diff=0 porte sur les prédictions arrondies ; la MAE du Parquet est documentée à 4.859 contre 4.858 avant arrondi. Voir la [consolidation](consolidation_step5.md).

**Date :** 14 décembre 2026  
**Script modifié :** `scripts/10_train_demand_mllib.py`  
**Archive de référence pré-correction :** `data/processed/archive_step5_pre_causal/` (`demand_best_model` + `ml_predictions.parquet`)  
**Nouvelles sorties validées :** `data/processed/models/demand_best_model` et `data/processed/ml_predictions.parquet`

---

## 1. Nature de la correction appliquée

Lors de l'audit en lecture seule (`docs/audit_step5_final.md`), l'ancienne variable `zone_train_mean` présentait deux défauts :
1. **Fuite temporelle intra-train (*in-sample target leakage*) :** elle était calculée sur l'ensemble des `403` heures du Train (`08–24 oct.`) puis jointe aux mêmes lignes d'entraînement, incluant donc $y(t)$ et les heures futures intra-train dans la feature de l'heure $t$.
2. **Dépendance externe du modèle sauvegardé :** `zone_train_stats` était calculée en dehors du `PipelineModel`.

### Nouvelle implémentation strictement causale (`zone_cum_mean`)
Dans `build_causal_features(df_hourly)` (`scripts/10_train_demand_mllib.py`), `zone_train_mean` a été remplacée par **`zone_cum_mean`** :
- Fenêtre ordonnée par zone et par heure : `Window.partitionBy("PULocationID").orderBy("pickup_hour")`
- Fenêtre strictement passée : `rowsBetween(Window.unboundedPreceding, -1)`
- Initialisée sur l'historique du **`1er` au `7 octobre 2026`** (`168` premières heures déjà présentes dans `hourly_demand.parquet` avant le filtre `>= 2026-10-08 00:00:00`).
- Vérification mathématique exécutée automatiquement sur `PULocationID = 237` :
  - `zone_cum_mean(2026-10-08 00:00) = 268.607143` (moyenne exacte sur les `168` h du `01–07 oct.`).
  - Avec `y(00:00) = 89`, `zone_cum_mean(2026-10-08 01:00) = 267.544379` (`(168 × 268.607143 + 89) / 169`, exact à `1e-9`).

---

## 2. Comparaison Avant vs Après correction (toutes métriques réelles)

Les périmètres (`263` zones / `258` zones actives), les splits (`Train = 105 989`, `Val = 22 618`, `Test = 22 881`), la grille d'hyperparamètres (`RF` et `GBT`) et la règle de sélection (minimum `RMSE` sur Validation) sont restés **strictement identiques**.

### A. Comparaison sur Validation (`86` h : `24/10 19h` → `28/10 08h`)

| Modèle | Périmètre | Avant `MAE` | Après `MAE` | Avant `RMSE` | Après `RMSE` | Avant `R²` | Après `R²` |
| :--- | :--- | ---: | ---: | ---: | ---: | ---: | ---: |
| `RF_trees30_depth8` | `263` zones | `4.164` | `4.167` | `13.918` | `13.942` | `0.9406` | `0.9404` |
| `RF_trees40_depth10` | `263` zones | `3.875` | `3.902` | `12.318` | `12.484` | `0.9535` | `0.9522` |
| `GBT_iter30_depth5_lr0.10` | `263` zones | `4.114` | `4.182` | `12.213` | `12.550` | `0.9543` | `0.9517` |
| **`GBT_iter50_depth6_lr0.08` [RETENU]** | **`263` zones** | `3.853` | **`3.853`** | `11.320` | **`11.296`** | `0.9607` | **`0.9609`** |
| **`GBT_iter50_depth6_lr0.08` [RETENU]** | **`258` actives** | `3.925` | **`3.925`** | `11.429` | **`11.405`** | `0.9606` | **`0.9608`** |

### B. Comparaison sur Test indépendant (`87` h : `28/10 09h` → `31/10 23h`)

| Modèle / Baseline | Périmètre | Avant `MAE` | Après `MAE` | Avant `RMSE` | Après `RMSE` | Avant `R²` | Après `R²` |
| :--- | :--- | ---: | ---: | ---: | ---: | ---: | ---: |
| `Baseline (lag_24h)` | `263` zones | `6.569` | `6.569` | `20.263` | `20.263` | `0.9111` | `0.9111` |
| `Baseline (lag_168h)` | `263` zones | `5.173` | `5.173` | `14.497` | `14.497` | `0.9545` | `0.9545` |
| `RF_trees40_depth10` | `263` zones | `4.992` | **`4.971`** | `15.204` | **`15.029`** | `0.9500` | **`0.9511`** |
| **`GBT_iter50_depth6_lr0.08` [RETENU]** | **`263` zones** | `4.893` | **`4.858`** | `14.178` | **`13.704`** | `0.9565` | **`0.9593`** |
| **`GBT_iter50_depth6_lr0.08` [RETENU]** | **`258` actives** | `4.985` | **`4.949`** | `14.315` | **`13.836`** | `0.9564` | **`0.9592`** |

### C. Impact journalier sur Test (focus Halloween `2026-10-31`)
- `2026-10-28` : `RMSE` `11.98` → `12.26`
- `2026-10-29` : `RMSE` `10.81` → **`10.68`**
- `2026-10-30` : `RMSE` `12.85` → **`12.62`**
- **`2026-10-31` (Halloween)** : `MAE` `6.65` → **`6.50`**, `RMSE` `18.89` → **`17.71`** (et `East Village` zone `79` : `RMSE` `68.53` → **`60.50`**).

---

## 3. Explication de l'impact de la correction

1. **Suppression totale de la fuite temporelle :** ni l'heure cible $t$, ni aucune observation future ne sont plus présentes dans `zone_cum_mean` à travers Train, Validation et Test.
2. **Gain réel de généralisation (`RMSE Test` `-0.474`, `R²` `+0.0028`) :**
   - L'ancienne `zone_train_mean` figeait chaque zone à sa moyenne moyenne sur `08–24 oct.`, créant un léger biais lorsque la demande évoluait vers fin octobre et incitant le modèle à exploiter une moyenne globale intra-train biaisée.
   - Avec `zone_cum_mean` (moyenne cumulative glissante jusqu'à $t-1$), l'information de niveau de fond suit la dérive lente du mois de façon homogène entre Train, Validation et Test, et l'arbre redistribue davantage de poids vers les signaux dynamiques pertinents (`lag_168h` : `59.38 %` → **`60.08 %`**, `rolling_mean_24h` : `3.42 %` → **`4.80 %`**).
3. **Autonomie et reproductibilité du modèle sauvegardé :**
   - Plus aucune jointure de table externe `zone_train_stats` n'est requise.
   - Le rechargement direct de `data/processed/models/demand_best_model` via `PipelineModel.load()` sur `df_test_raw` reproduit les **`22 881`** prédictions Test avec **`max_diff = 0.000000`**.
   - La relecture indépendante de `data/processed/ml_predictions.parquet` (`45 499` lignes) confirme exactement les métriques rapportées (`Val RMSE=11.296`, `Test RMSE=13.704`, `R²=0.9593`).
