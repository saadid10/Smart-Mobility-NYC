# Smart Mobility — NYC Urban Mobility Intelligence

Projet de cinquième année Ingénierie IA & Data (EMSI). Il analyse les **prises en charge observées** des taxis jaunes NYC TLC, les relations origine–destination et une prévision horaire par zone. Le nombre de pickups observés sert d'approximation opérationnelle de la demande ; il ne mesure pas les clients non servis. Le dashboard React/FastAPI présente des **résultats historiques validés**, sans flux taxi en direct ni calcul Spark à la requête.

**Auteurs :** Mahdi El Meskini · Saad Eddine Id-Haissoun · Ziad Zarhoun

**Périmètre : janvier, avril, juillet et octobre 2026, quatre mois discontinus.** Les branches GraphX et Structured Streaming partent des trajets préparés et ne dépendent pas du modèle ML. Voir [l'architecture réelle](docs/final_project_architecture.md), [la traçabilité](docs/final_data_lineage.md), [le rapport d'audit 10A](docs/step10A_final_validation_report.md) et [la checklist](docs/final_quality_checklist.md).

## Résultats vérifiés

| Objet | Résultat et périmètre |
|---|---|
| Préparation | 15 452 332 trajets bruts ; 15 452 230 nettoyés ; 102 exclus ; 15 427 659 pickups géographiques ; 263 zones TLC ; 776 376 cellules zone-heure |
| Prévision MLlib | `jan_apr_LR`, choisi sur validation du 8–19 juillet ; test indépendant du 20–31 juillet, 75 744 observations : MAE 3,8801, RMSE 10,0957, R² 0,9626 bruts ; MAE 3,7623, RMSE 10,0824, R² 0,9627 après correction des valeurs négatives à zéro |
| GraphX | Octobre 2026 : 263 sommets, 37 135 arêtes orientées, 4 337 309 trajets représentés, 6 composantes faibles |
| Structured Streaming | Rejeu historique local du 1 octobre 2026 : 145 831 événements = 145 634 pickups admissibles + 197 événements de zones spéciales ; 24 micro-batches et 24 commits ; reprise contrôlée après le batch 11 ; zéro différence sur 3 332 cellules comparées au batch |

Le protocole ML est **rolling one-step-ahead** avec observations passées réelles : il n'est pas une prévision autonome sur plusieurs jours. R² n'est pas une « accuracy ». Les prédictions brutes négatives sont conservées dans les artefacts (12 565 sur le test) ; la variante corrigée à zéro est affichée comme politique distincte. Une performance variable selon les zones, les fortes demandes et les saisons limite la généralisation.

## Architecture et technologies

```text
NYC TLC → acquisition / SHA-256 → nettoyage Spark → grille zone × heure
                                        ├→ analyses RDD / Spark SQL
                                        ├→ features causales → MLlib Colab CPU → exports 8E
                                        ├→ OD octobre → GraphX Scala → exports 6D
                                        └→ rejeu local 1 octobre → Structured Streaming → exports 7D
Exports validés + GeoJSON TLC → FastAPI / PyArrow → React / TypeScript / Vite
                                      MapLibre / deck.gl / Recharts / Tailwind
```

Les cartes 3D affichent des extrusions statistiques de zones et des arcs OD agrégés, pas des bâtiments, itinéraires routiers ou trajectoires GPS. L'interface utilise les 263 géométries locales TLC, avec repli 2D si WebGL ou les tuiles externes posent problème. La source des trajets et zones est [NYC TLC Trip Record Data](https://www.nyc.gov/site/tlc/about/tlc-trip-record-data.page). Les fonds externes conservent l'attribution affichée par MapLibre à OpenStreetMap/OpenFreeMap selon le style utilisé ; les géométries TLC sont créditées NYC TLC.

## Les cinq pages

| Page | Rôle et période |
|---|---|
| Overview | Vue historique des agrégats d'octobre 2026 |
| Demand Analytics | Quatre mois sélectionnés ; volumes observés, filtres et carte 2D/3D |
| Mobility Network | Graphe GraphX OD d'octobre, corridors et arcs 3D |
| AI Forecasting | Validation/test de juillet du modèle figé, métriques brutes et corrigées, carte et séries |
| Streaming Monitor | Animation navigateur de 24 micro-batches enregistrés le 1 octobre ; checkpoint et contrôle batch |

## Installation et démarrage Windows

Python stable 3.11.9 dans `.venv`, Java 17, Node.js/npm et une copie des **exports validés** sont nécessaires. `requirements-lock-tested.txt` et `frontend/package-lock.json` fixent les dépendances. Les données brutes et gros artefacts ne sont pas versionnés ; demander l'archive scientifique au responsable du groupe puis vérifier les manifestes. Voir le [guide Windows complet](docs/project_execution_guide.md) pour la liste exacte, les commandes d'installation et le diagnostic.

### Cloner et fournir les artefacts historiques

```powershell
git clone https://github.com/Mehdi77-dev/smart-mobility-nyc.git
Set-Location smart-mobility-nyc
```

Le dépôt contient les agrégats et exports compacts requis par les cinq pages, mais pas les sources brutes TLC, trajets nettoyés, checkpoints Spark ni pipelines modèles MLlib. Les prédictions exportées des six candidats, sur les trois splits, sont conservées pour l'API AI Forecasting. Si un export léger est absent du clone, obtenir auprès du responsable du projet l'archive de **runtime dashboard** produite depuis les chemins listés ci-dessous, la décompresser à la racine en préservant exactement `data/` et `frontend/public/taxi_zones_4326.geojson`, puis exécuter `scripts/step10a_verify_artifacts.py`. Ne pas extraire les datasets bruts ou checkpoints dans le runtime ; ils ne sont pas utilisés par le dashboard. Aucun lien d'artefacts séparé n'est configuré dans ce dépôt.

Artefacts conservés dans Git :

- `data/processed/hourly_demand.parquet/`, `ml_predictions.parquet/` pour Overview.
- `hourly_demand_2026_seasons_v1.parquet/`, `step8c_manifest_v1.json` et `taxi_zones_4326.geojson` pour Demand Analytics.
- `step8e_v1/{api_summary,evaluation_manifest,evaluation_results,metrics,protocol_frozen}` et les prédictions Parquet des six modèles (`april_LR`, `april_RF`, `april_GBT`, `jan_apr_LR`, `jan_apr_RF`, `jan_apr_GBT`) pour `train`, `validation` et `test` ; `step8d_colab_v1/baselines_validation.json`.
- Les seuls exports GraphX interrogés par le service : vertices, edges OD, résumé d'analyse, métriques vertex et corridors du run octobre documenté.
- `data/streaming_replay/monitor_exports/step7D_20261215T143653Z_938c2ad4/{monitor,frames,audit,manifest}.json`.
- Copie navigateur `frontend/public/taxi_zones_4326.geojson`.

Les sources NYC TLC restent attribuées dans les sections ci-dessus. Les tuiles cartographiques utilisent leurs attributions visibles OpenFreeMap/OpenStreetMap. Aucun fichier de licence de code n'est ajouté ; le choix d'une licence est à confirmer par les auteurs.

```powershell
# Depuis la racine ; les scripts détectent un serveur déjà actif et ne tuent aucun processus.
powershell -NoProfile -ExecutionPolicy Bypass -File .\scripts\check_dashboard.ps1
powershell -NoProfile -ExecutionPolicy Bypass -File .\scripts\start_backend.ps1
# Dans un second terminal :
powershell -NoProfile -ExecutionPolicy Bypass -File .\scripts\start_frontend.ps1
```

Ouvrir `http://127.0.0.1:5173/#/overview` dans Edge ; API `http://127.0.0.1:8000/docs`. Le dashboard est en lecture seule et ne requiert aucune session Spark.

```powershell
$env:PYTHONPATH = (Join-Path (Get-Location) 'backend')
.\.venv\Scripts\python.exe -m pytest backend\tests -q
.\.venv\Scripts\python.exe scripts\step10a_verify_artifacts.py
Set-Location frontend
npm.cmd test
npm.cmd run lint
npm.cmd run build
```

## Organisation et limites

`scripts/` contient les traitements historiques et les contrôles légers ; `notebooks/` contient l'expérience Colab ; `data/raw/`, `data/processed/` et `data/streaming_replay/` portent les sources et exports ; `backend/` fournit l'API ; `frontend/` les cinq pages ; `docs/` les protocoles et rapports ; `artifacts/step10A/` les preuves d'audit. Les scripts Spark historiques ne doivent pas être relancés pour démarrer le dashboard. L'étude ne couvre ni une année complète, ni une exploitation taxi live, ni une reprise après panne brutale ou une scalabilité distribuée. Les mesures de performance et l'état des vérifications sont consignés dans [le rapport 10A](docs/step10A_final_validation_report.md).
