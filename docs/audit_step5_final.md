# Audit Final en Lecture Seule — Étape 5 (Spark MLlib)

> **AUDIT HISTORIQUE — AVANT correction causale.** Malgré le nom « final », cet audit porte sur zone_train_mean et les anciens scores (RMSE test 14.178). La correction zone_cum_mean est appliquée ; scores courants : MAE 4.858, RMSE 13.704, R² 0.9593. Voir la [correction](step5_causal_correction_report.md) et la [consolidation](consolidation_step5.md) pour les fuseaux et les prétraitements. Contenu initial conservé.

**Date de l'audit :** 14 décembre 2026  
**Auditeur :** Senior Big Data Engineer & Technical Auditor  
**Mode :** Lecture seule (*Read-Only*). Aucun script, modèle, fichier Parquet ou dataset n'a été modifié.  
**Éléments inspectés :**
- Code source : `scripts/10_train_demand_mllib.py` (`578` lignes)
- Rapport : `docs/step5_ml_report.md`
- Prédictions sauvegardées : `data/processed/ml_predictions.parquet` (`45 499` lignes × `17` colonnes)
- Modèle sauvegardé : `data/processed/models/demand_best_model` (`5` stages : `StringIndexer` ×2, `OneHotEncoder`, `VectorAssembler`, `GBTRegressor`)

---

## 1. Vérification de `zone_train_mean` et du Temporal Leakage

### Calcul exact observé dans le code (`scripts/10_train_demand_mllib.py`, lignes 286–292)
```python
zone_train_stats = (
    df_train_raw.groupBy("PULocationID")
    .agg(F.avg("pickup_count").alias("zone_train_mean"))
)
df_train_raw = df_train_raw.join(F.broadcast(zone_train_stats), on="PULocationID", how="left").fillna({"zone_train_mean": 0.0})
df_val_raw = df_val_raw.join(F.broadcast(zone_train_stats), on="PULocationID", how="left").fillna({"zone_train_mean": 0.0})
df_test_raw = df_test_raw.join(F.broadcast(zone_train_stats), on="PULocationID", how="left").fillna({"zone_train_mean": 0.0})
```

### Diagnostic de fuite temporelle
1. **Sur Validation et Test :** `zone_train_mean` est calculée exclusivement sur `df_train_raw` (`2026-10-08 00:00` → `2026-10-24 18:00`). Aucune observation de Validation ni de Test n'entre dans cette moyenne. Il n'y a donc **pas de fuite du futur de Val/Test vers Train**, ni de Test vers le modèle.
2. **À l'intérieur du jeu d'entraînement (`df_train_raw`) :** **OUI, il existe une fuite temporelle intra-train (*in-sample target leakage*).**
   - `zone_train_mean` est calculée sur **toutes** les `403` heures de `df_train_raw`, puis jointe à **ces mêmes lignes** d'entraînement.
   - Par conséquent, pour prédire une ligne d'entraînement à l'heure $t$ (ex. le `2026-10-08 à 08h`), la feature `zone_train_mean` contient déjà sa propre cible $y(t)$ ainsi que les cibles futures de la zone jusqu'au `2026-10-24 à 18h` ($y(t+1), \dots, y(T_{\text{train}})$).
   - *Impact réel estimé :* modéré sur ce jeu car l'importance de `zone_train_mean` dans le `GBT` retenu est de **`0.0221` (`2.21 %`)**, et la même variable reste constante sur Val/Test (où elle n'a causé aucun surapprentissage apparent puisque le `GBT` bat les baselines sur Test). Toutefois, sur le plan méthodologique pour une stratégie *rolling one-step-ahead*, elle viole la causalité stricte sur les observations du Train.
   - *Point d'architecture associé :* `zone_train_stats` est calculée hors du `PipelineModel` (`stages` ne contient pas cette table de référence), ce qui signifie que le modèle sauvegardé `demand_best_model` ne peut pas être appliqué directement à de nouvelles données brutes sans recalculer/joindre `zone_train_mean` au préalable.

### Solutions causales recommandées (sans application à ce stade)
- **Solution 1 (la plus pure pour le *rolling one-step-ahead*) :** remplacer `zone_train_mean` par une **moyenne historique cumulative strictement passée** (*expanding window*) :
  `F.avg("pickup_count").over(Window.partitionBy("PULocationID").orderBy("pickup_hour").rowsBetween(Window.unboundedPreceding, -1))`
  calculée **avant** le filtre `>= 2026-10-08 00:00:00` (ainsi les `168` heures du `1er` au `7 octobre` initialisent déjà la moyenne dès la première ligne de Train, et pour toute ligne $t$ de Train, Val ou Test, seules les heures `< t` sont utilisées).
- **Solution 2 (alternative simple et fixe pour l'inférence) :** calculer `zone_warmup_mean` uniquement sur la fenêtre d'amorçage **`2026-10-01 00:00` → `2026-10-07 23:00`** (`168` heures précédant le Train), garantissant `t_stat < t_train` pour 100 % des lignes tout en produisant une table de référence statique exportable.
- **Solution 3 (minimale) :** tester le retrait pur de `zone_train_mean` (puisque `rolling_mean_24h` et `lag_168h` capturent déjà le niveau propre à chaque zone) et vérifier si `demand_best_model` devient 100 % autonome.

---

## 2. Vérification de la sélection du modèle

### Preuve de sélection exclusive sur Validation
Dans `scripts/10_train_demand_mllib.py` (lignes 400–430) :
- Les 4 candidats (`RF_trees30_depth8`, `RF_trees40_depth10`, `GBT_iter30_depth5_lr0.10`, `GBT_iter50_depth6_lr0.08`) sont entraînés sur `train_df` et comparés sur `val_df` via `val_all["rmse"]` (`263` zones).
- **`GBT_iter50_depth6_lr0.08`** obtient la plus faible erreur de Validation parmi les modèles MLlib (`RMSE = 11.320`, `MAE = 3.853`, `R² = 0.9607`) et est verrouillé comme `best_entry` avant tout appel à `test_df`.
- Le jeu de **Test** (`test_df`, lignes 436–453) n'intervient qu'à l'étape suivante pour l'évaluation finale, sans aucune boucle de sélection ni modification d'hyperparamètres.

### Pourquoi `Baseline (lag_168h)` bat le GBT sur Validation
- **Validation (`24/10 19h` → `28/10 08h`, `86` h)** couvre une fin de semaine et un début de semaine ordinaires d'octobre, sans événement exceptionnel majeur : la demande horaire par zone à NYC répète très fidèlement celle d'exactement 7 jours plus tôt (`lag_168h` atteint déjà `RMSE = 10.015`, `MAE = 3.641`, `R² = 0.9693`).
- À l'inverse, un `GBTRegressor` contraint (`maxDepth=6`, `maxIter=50`, `stepSize=0.08`, `subsamplingRate=0.8`) opère un lissage sur une distribution très asymétrique (`médiane = 1`, `max = 875`), introduisant un léger biais résiduel sur des créneaux réguliers alors que `lag_168h` réplique exactement le niveau de la zone 7 jours avant.
- **Sur le Test (`28/10 09h` → `31/10 23h`, `87` h)**, qui intègre la montée d'activité pré-week-end et le pic événementiel d'Halloween (`31/10`), `lag_168h` seul devient rigide (`RMSE = 14.497`, `MAE = 5.173`, `R² = 0.9545`), tandis que **`GBT_iter50_depth6_lr0.08`** combine `lag_168h` (`59.38 %`) avec la dynamique récente (`rolling_mean_24h`, `rolling_mean_3h`, `lag_1h`, heure, zone) et **surpasse toutes les baselines** (`RMSE = 14.178`, `MAE = 4.893`, `R² = 0.9565`).

### Distinction claire
- **Meilleur modèle MLlib :** `GBT_iter50_depth6_lr0.08` (meilleur modèle appris sur Validation *et* sur Test).
- **Meilleure méthode globale :**
  - Sur **Validation** : `Baseline (lag_168h)` (`RMSE = 10.015` vs `11.320` pour le GBT).
  - Sur **Test** : `GBT_iter50_depth6_lr0.08` (`RMSE = 14.178` vs `14.497` pour `lag_168h`).

---

## 3. Vérification du protocole temporel

- **Strictement chronologique :** vérifié dans `10_train_demand_mllib.py` (lignes 243–270) et sur disque dans `ml_predictions.parquet` (`45 499` lignes) :
  - **Train** (`403` h, `105 989` lignes) : `2026-10-08 00:00` → `2026-10-24 18:00`
  - **Validation** (`86` h, `22 618` lignes) : `2026-10-24 19:00` → `2026-10-28 08:00` *(affiché `2026-10-24 18:00` → `2026-10-28 07:00` en UTC sous PyArrow)*
  - **Test** (`87` h, `22 881` lignes) : `2026-10-28 09:00` → `2026-10-31 23:00` *(affiché `2026-10-28 08:00` → `2026-10-31 22:00` en UTC sous PyArrow)*
  - Aucune superposition temporelle ; aucun `randomSplit` ni `CrossValidator` aléatoire.
- **Features causales à l'heure $t$ :** `lag_1h`, `lag_2h`, `lag_24h`, `lag_168h`, `rolling_mean_3h` (`rowsBetween(-3, -1)`), `rolling_mean_24h` (`rowsBetween(-24, -1)`), variables calendaires et statiques n'utilisent aucune information $\ge t$. Toutes les colonnes contemporaines de l'heure $t$ (`avg_*`, `total_revenue_clean`, `ehail_trip_count`, `negative_amount_count`) sont exclues. *(Seule réserve : `zone_train_mean` intra-train traitée en section 1).*
- **Compatibilité *rolling one-step-ahead* :** lors de l'inférence à horizon `+1h` (prédiction de l'heure $t$ formulée à la fin de l'heure $t-1$), les `pickup_count` observés jusqu'à $t-1$ sont réellement disponibles. L'utilisation des lags réels jusqu'à $t-1$ en Validation et Test est donc **pleinement conforme** à un scénario *rolling one-step-ahead* à horizon 1 heure.

---

## 4. Vérification de la reproductibilité

La relecture directe et indépendante (via PyArrow/Pandas, sans modifier aucun fichier) de `data/processed/ml_predictions.parquet` (`45 499` lignes) confirme la reproductibilité exacte des chiffres du rapport `docs/step5_ml_report.md` :

| Jeu & Périmètre | Modèle / Colonne | `MAE` (recalculé vs rapport) | `RMSE` (recalculé vs rapport) | `R²` (recalculé vs rapport) | Concordance |
| :--- | :--- | :---: | :---: | :---: | :---: |
| **Val — `263` zones** (`22 618` l.) | `pred_best_model` (`GBT`) | `3.853` vs `3.853` | `11.320` vs `11.320` | `0.9607` vs `0.9607` | **EXACTE** |
| **Val — `258` actives** | `pred_best_model` (`GBT`) | `3.925` vs `3.925` | `11.429` vs `11.429` | `0.9606` vs `0.9606` | **EXACTE** |
| **Val — `263` zones** | `pred_baseline_lag24` | `7.462` vs `7.462` | `26.274` vs `26.274` | `0.7884` vs `0.7884` | **EXACTE** |
| **Test — `263` zones** (`22 881` l.) | `pred_best_model` (`GBT`) | `4.893` vs `4.893` | `14.178` vs `14.178` | `0.9565` vs `0.9565` | **EXACTE** |
| **Test — `258` actives** | `pred_best_model` (`GBT`) | `4.985` vs `4.985` | `14.315` vs `14.315` | `0.9564` vs `0.9564` | **EXACTE** |
| **Test — `263` zones** | `pred_baseline_lag24` | `6.569` vs `6.569` | `20.263` vs `20.263` | `0.9111` vs `0.9111` | **EXACTE** |

- **Vérification des zones :** `ml_predictions.parquet` contient bien **`263` zones distinctes** en Validation et **`263` zones distinctes** en Test ; le sous-ensemble `is_active_zone == True` compte **`258` zones** et n'est utilisé qu'au moment de l'évaluation complémentaire.
- **Vérification du modèle sauvegardé :** `data/processed/models/demand_best_model` existe et contient les 5 stages attendus (`0_StringIndexer`, `1_StringIndexer`, `2_OneHotEncoder`, `3_VectorAssembler`, `4_GBTRegressor`).

---

## 5. Synthèse de classification et recommandations

| Point audité | Statut | Justification & Action recommandée (non appliquée) |
| :--- | :---: | :--- |
| **Calcul de `zone_train_mean` (fuite intra-train)** | **`À CORRIGER`** | Calculée sur tout le Train (`08–24 oct.`) puis réappliquée aux mêmes lignes d'entraînement (introduit une fuite intra-train de $y(t)$ et du futur intra-train, et rend le `PipelineModel` dépendant d'une colonne externe non incluse dans le pipeline). **Correction proposée :** remplacer par la moyenne cumulative strictement passée `rowsBetween(unboundedPreceding, -1)` (ou moyenne fixe sur `01–07 oct.`, ou suppression de cette feature). |
| **Séparation chronologique 70/15/15 & stratégie rolling 1h** | **`VALIDÉ`** | Ordre temporel strict vérifié, aucun `randomSplit`/`CrossValidator`, lags `t-1..t-168` conformes à une prédiction à 1 heure. |
| **Sélection du modèle sur Validation & indépendance du Test** | **`VALIDÉ`** | `GBT_iter50_depth6_lr0.08` choisi uniquement sur RMSE Validation ; Test totalement préservé jusqu'à l'évaluation finale. |
| **Conservation des 263 zones + évaluation séparée sur 258 actives** | **`VALIDÉ`** | Aucun filtrage par `is_active_zone` lors du split ou de l'entraînement ; deux jeux de métriques distincts présentés. |
| **Reproductibilité des métriques (`ml_predictions.parquet`)** | **`VALIDÉ`** | 100 % des métriques recalculées concordent à la décimale près avec `docs/step5_ml_report.md`. |
| **Décalage UTC PyArrow (`pickup_hour`) & autonomie du modèle sauvegardé** | **`À SURVEILLER`** | PyArrow lit `pickup_hour` en UTC (`-1h` vs heure locale Spark `UTC+1`). Dans Streamlit/Streaming, toujours exploiter `pickup_date` + `hour` ou normaliser le fuseau horaire ; et si `zone_train_mean` est remplacée par une fenêtre causale ou supprimée, réexporter `demand_best_model` pour qu'il soit autonome. |
