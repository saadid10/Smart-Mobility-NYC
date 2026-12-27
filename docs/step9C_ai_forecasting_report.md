# Étape 9C — AI Forecasting

**Statut : implémentation et contrôles locaux terminés ; validation métier par l’utilisateur attendue.** La page `#/forecasting` consulte exclusivement les prédictions historiques validées aux étapes 8D/8E. Aucun modèle n’a été rechargé dans FastAPI, ajusté ou réentraîné.

## Sources et périmètre

- `data/processed/step8e_v1/predictions/{modèle}/{train|validation|test}/` : six jeux de prédictions Parquet, avec `label`, `prediction` et `prediction_clipped`.
- `data/processed/step8e_v1/metrics.json` : métriques Train/Validation/Test des six modèles, et Validation/Test des deux baselines. Les baselines ne disposent pas de prédictions Parquet exportées : elles ne peuvent pas être recalculées après filtrage.
- `data/processed/step8e_v1/protocol_frozen.json`, `api_summary.json`, `data/processed/step8d_colab_v1/` et rapports [8D](step8D_ml_training_report.md) et [8E](step8E_final_evaluation_report.md).
- Géométries locales : `frontend/public/taxi_zones_4326.geojson`, 263 zones géographiques TLC, EWR inclus.

Le choix de **`jan_apr_LR`** a été figé sur la validation du **8 au 19 juillet 2026**. Le test indépendant couvre le **20 au 31 juillet 2026**. Le train court couvre le 8–30 avril, et le train multi-mois le 8–31 janvier plus le 8–30 avril. Les quatre mois observés en 2026 sont discontinus. Les résultats historiques d’octobre de l’ancien modèle restent un autre périmètre ; ils ne sont pas ajoutés aux métriques de juillet.

La méthode est **rolling one-step-ahead** : les historiques réels des heures antérieures sont disponibles à chaque pas. La page ne revendique aucune prévision autonome en temps réel ou à plusieurs jours. R² est un coefficient de détermination, et non une proportion de prévisions correctes.

## Contrôle des chiffres

Le service a relu les **75 744** lignes Parquet du modèle sélectionné sur le test et recalculé les métriques à partir des prédictions individuelles. L’écart avec `metrics.json` est inférieur à `1e-8` pour MAE/RMSE et `1e-9` pour R².

| Politique | MAE | RMSE | R² | Biais prédiction − réel | Prédictions brutes négatives |
| --- | ---: | ---: | ---: | ---: | ---: |
| Brute, référence scientifique | 3,8801 | 10,0957 | 0,9626 | +0,5507 | 12 565 / 75 744, 16,59 % |
| Corrigée à zéro, usage opérationnel | 3,7623 | 10,0824 | 0,9627 | +0,6685 | 12 565 avant correction |

Le nombre de lignes des 263 zones et des douze séries journalières est conservé : **75 744** dans chaque regroupement. Les métriques filtrées sont recalculées sur leurs lignes Parquet exactes. RMSE vient de la moyenne des erreurs quadratiques, et R² de la somme des carrés globale du filtre ; aucun score de zone n’est moyenné pour produire un score global. Une absence de lignes est affichée comme « données indisponibles », jamais comme une demande nulle.

| Modèle | RMSE validation | RMSE test | MAE test | R² test |
| --- | ---: | ---: | ---: | ---: |
| april_LR | 11,5181 | 10,0131 | 3,7355 | 0,9632 |
| **jan_apr_LR · choisi sur validation** | **10,8791** | **10,0957** | **3,8801** | **0,9626** |
| april_RF | 13,3749 | 12,7845 | 4,0210 | 0,9400 |
| jan_apr_RF | 13,0429 | 12,9314 | 4,0459 | 0,9386 |
| april_GBT | 13,2759 | 12,9498 | 4,2151 | 0,9384 |
| jan_apr_GBT | 12,8131 | 12,5064 | 4,1644 | 0,9426 |
| lag24 | 18,9272 | 19,5932 | 5,6944 | 0,8591 |
| lag168 | 16,1444 | 11,9516 | 4,0911 | 0,9476 |

Le modèle `april_LR` a un RMSE légèrement inférieur sur le **test**, mais cela ne change pas le choix figé en validation. Pour `jan_apr_LR`, le RMSE Train/Validation/Test est 11,5870 / 10,8791 / 10,0957. Cet écart ne démontre pas une absence générale d’overfitting : la distribution et la saison changent. Dans le test, les **865** observations avec au moins 250 pickups présentent un biais brut de **−13,18 pickups** : les fortes demandes sont sous-estimées en moyenne, malgré le biais global positif.

## Endpoints FastAPI

Routes documentées par OpenAPI dans `http://127.0.0.1:8000/docs` :

| Route | Contenu |
| --- | --- |
| `GET /api/ai-forecast/protocol` | Modèle retenu, entrées, périodes, protocole et limites. |
| `GET /api/ai-forecast/models` | Six modèles et deux baselines, métriques agrégées par split, sources. |
| `GET /api/ai-forecast/summary` | Résumé du modèle retenu sur validation et test. |
| `GET /api/ai-forecast/analysis` | Métriques exactes, séries jour/heure, segments zone/borough/heure/niveau de demande et histogramme des résidus. |

`/analysis` accepte `model`, `split=train|validation|test`, `policy=raw|clipped`, `zone_id`, `borough`, `start_date`, `end_date` et `granularity=day|hour`. Les réponses contiennent les filtres, le périmètre temporel, le fuseau `America/New_York`, l’effectif et le chemin de l’artefact. Les modèles de baseline sont disponibles dans `/models`, mais `/analysis` refuse leur filtrage avec HTTP 422, car les prédictions correspondantes n’ont pas été exportées. Le serveur utilise PyArrow et ne lance pas Spark.

## Interface et carte

La sidebar mène à `#/forecasting`. La page affiche KPI, courbes réelle/prédite, comparaison scientifique, Train/Validation/Test, résidus, segments, demande forte et carte MAE/RMSE/biais par zone. Les séries additionnent les pickups des zones sélectionnées par jour ou par heure ; les KPI portent sur les observations zone-heure du même filtre. La carte réutilise le worker MapLibre, les géométries TLC locales, les délais de chargement et le fond local validés en 9A.1. Une valeur absente reste grise ; le biais a une échelle divergente. Le clic sur une zone synchronise le filtre. Les tableaux comparatifs globaux sont explicitement distingués des métriques filtrées. Les filtres n’influencent ni la sélection historique du modèle ni les périodes d’entraînement.

Les captures réelles sont [desktop](../artifacts/step9c_forecast_desktop.png), [mobile](../artifacts/step9c_forecast_mobile.png) et [fallback sans tuiles](../artifacts/step9c_forecast_fallback.png).

## Vérifications exécutées

- Backend : `pytest backend/tests -q` avec `PYTHONPATH=backend` → **19 tests réussis**, y compris métriques brutes/corrigées, conservation des séries/zones, filtre date+zone+borough, période vide, R² global et protocole figé.
- Frontend : `npm.cmd test` → **11 tests réussis** ; `npm.cmd run lint` → succès ; `npm.cmd run build` → succès. Vite signale seulement la taille de bundles MapLibre/Recharts, sans échec de compilation.
- Edge réel : les routes API et le GeoJSON local ont répondu HTTP 200 ; carte `data-map-ready=true`, **263** géométries. Le contrôle clipping puis borough Queens a conservé la carte active ; la navigation Overview, Demand Analytics et Mobility Network est restée fonctionnelle. À **390 px**, aucun débordement horizontal. La carte de secours reste active avec les tuiles externes volontairement bloquées. Les `ERR_ABORTED` observés correspondent à des requêtes interrompues par les remontages React ou les changements de navigation ; aucune exception JavaScript n’a été relevée.
- Mesure locale FastAPI sur Windows : `/protocol` 10,1 ms (2,4 Ko), `/models` 7,7 ms (8,8 Ko), analyse test déjà en cache 23,3 ms (86,5 Ko), analyse filtrée Queens 450,6 ms (31,1 Ko). Une analyse horaire **non mise en cache** de 75 744 observations a pris **1,87 s** (152 Ko). La mémoire RSS du processus serveur a évolué de **317,1 à 322,1 Mo** pendant cette dernière requête. Ce sont des mesures ponctuelles locales, pas une garantie de latence.

## Démarrage sous PowerShell

Depuis la racine du projet, dans deux terminaux :

```powershell
$env:PYTHONPATH='backend'
& 'C:\Users\Mahdi\AppData\Local\Temp\smart-mobility-python311\python.exe' -m uvicorn app.main:app --host 127.0.0.1 --port 8000
```

```powershell
Set-Location frontend
& 'C:\Program Files\nodejs\npm.cmd' run dev -- --host 127.0.0.1 --port 5173
```

Ouvrir `http://127.0.0.1:5173/#/forecasting`. Aucune nouvelle dépendance ni traitement Spark n’est nécessaire.

## Limites et arrêt

Les baselines n’ont que des métriques agrégées. Leurs résultats filtrés, leur histogramme et leur carte sont donc indisponibles. Les données ont quatre mois non consécutifs, avec un seul mois par saison ; la généralisation annuelle n’est pas démontrée. Le protocole rolling one-step-ahead suppose l’accès aux observations récentes réelles. L’étape 9D n’a pas été commencée.
