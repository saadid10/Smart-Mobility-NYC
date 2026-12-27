# Traçabilité finale des données — 10A

Les valeurs de cette page sont issues de `artifacts/step10A/artifact_audit.json`, des manifestes des étapes 8A–8E, 6B–6D et 7C–7D. Le contrôle 10A lit les métadonnées et colonnes nécessaires avec PyArrow, sans recalcul Spark. La source officielle est [NYC TLC Trip Record Data](https://www.nyc.gov/site/tlc/about/tlc-trip-record-data.page) ; le référentiel [NYC Taxi Zones](https://data.cityofnewyork.us/Transportation/NYC-Taxi-Zones/8meu-9t5y) fournit les zones. Les empreintes SHA-256 locales des quatre Parquet bruts concordent avec le manifeste 8B ; le GeoJSON concorde avec 8C.

## Matrice source → visualisation

| Étape / artefact | Manifestes et période | Contrôle 10A | Usage final |
|---|---|---|---|
| `data/raw/yellow_tripdata_2026-{01,04,07,10}.parquet` | 8A/8B ; quatre mois discontinus | 15 452 332 lignes, SHA-256 concordants ; schémas bruts 20/21 colonnes | Source scientifique, jamais chargée par l'API |
| Trajets nettoyés `data/processed/` | 8B ; mêmes quatre mois | 15 452 230 conservés, 102 exclus ; 15 427 659 pickups géographiques admissibles | Préparation des branches demand/ML/GraphX/streaming |
| `hourly_demand_2026_seasons_v1.parquet` | `step8c_manifest_v1.json` ; janvier/avril/juillet/octobre | 776 376 clés zone-heure uniques, 263 zones ; somme des pickups concordante ; cellules zéro explicites | Demand Analytics |
| Features multi-mois 8C | Rapport/dictionnaire 8C ; historiques séparés par mois | 599 640 lignes ; fenêtres passées partitionnées par zone, année, mois | Entrée figée de l'expérience 8D |
| `step8e_v1/predictions/` et métriques | Protocole 8D/rapport 8E ; validation 8–19 juillet, test 20–31 juillet | 75 744 lignes pour chaque split ; métriques test recomputées sur l'export | AI Forecasting ; clipping à zéro indiqué explicitement |
| `graph/2026-10/` | Exports 6B, analyses 6C/6D ; octobre seulement | 263 sommets, 37 135 arêtes, 4 337 309 trajets ; degrés et strengths revérifiés | Mobility Network |
| `streaming_replay/monitor_exports/` | 7D ; 1 octobre 2026 | 24 batches/commits/offsets ; 145 831 événements ; 3 332 cellules, zéro différence | Streaming Monitor, rejeu historique enregistré |
| `taxi_zones_4326.geojson` et copie `frontend/public/` | Zones TLC WGS84, manifeste 8C | 263 polygones, SHA-256 de l'artefact traité concordant | Cartes 2D/3D et fallback local |
| `hourly_demand.parquet`, `ml_predictions.parquet` | Étape 5 ; octobre 2026 | Présence vérifiée par `/api/health` ; périmètre distinct des résultats 8E | Overview historique |

## Conservation par mois

| Mois 2026 | Brut | Nettoyé | Exclu | Pickups géographiques | Cellules zone-heure | Features ML |
|---|---:|---:|---:|---:|---:|---:|
| Janvier | 3 724 889 | 3 724 881 | 8 | 3 718 951 | 195 672 | 151 488 |
| Avril | 3 831 240 | 3 831 228 | 12 | 3 825 196 | 189 360 | 145 176 |
| Juillet | 3 530 109 | 3 530 062 | 47 | 3 523 862 | 195 672 | 151 488 |
| Octobre | 4 366 094 | 4 366 059 | 35 | 4 359 650 | 195 672 | 151 488 |
| **Total** | **15 452 332** | **15 452 230** | **102** | **15 427 659** | **776 376** | **599 640** |

Les zones spéciales 264 et 265 sont conservées dans les événements nettoyés, mais ne possèdent pas de polygone dans les 263 zones géographiques. Une cellule de la grille horaire validée avec compteur nul représente zéro pickup ; une période absente ou un snapshot non encore joué reste une donnée indisponible. Les heures sont des heures civiles `America/New_York`. Aucune interpolation des huit mois absents n'est réalisée. La cible ML est le **nombre de pickups observés**, approximation opérationnelle de la demande, et non la demande latente incluant les clients non servis.

## Sous-périmètres à ne pas mélanger

- AI Forecasting principal : `jan_apr_LR`, évaluation rolling one-step-ahead de juillet ; octobre est une expérience historique séparée.
- GraphX : relations OD d'octobre 2026 seulement ; les arcs ne représentent pas des routes parcourues.
- Structured Streaming : une journée locale du 1 octobre 2026, arrêt contrôlé après le batch 11 et reprise au batch 12.
- Overview : anciens agrégats d'octobre ; Demand Analytics : les quatre mois sélectionnés. Aucun de ces périmètres ne correspond à toute l'année 2026.

Le manifeste d'acquisition individuel d'octobre n'est pas présent dans `data/raw/manifests/` ; la provenance et l'empreinte de ce fichier sont documentées dans le manifeste consolidé 8B. Les fichiers scientifiques ne sont pas versionnés par Git et doivent être transmis avec leurs manifestes, puis contrôlés avant la démonstration.
