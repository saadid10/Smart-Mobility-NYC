# Architecture finale réelle — Smart Mobility (10A)

## Périmètre

Application locale Windows : exports historiques immuables → FastAPI/PyArrow en lecture seule → cinq pages React. Le serveur HTTP ne lance ni Spark, ni GraphX, ni MLlib. Le modèle `jan_apr_LR` et les résultats 7D sont des artefacts de traitements antérieurs. Les quatre mois étudiés sont janvier, avril, juillet et octobre 2026, sans continuité annuelle implicite.

```mermaid
flowchart LR
  TLC[NYC TLC : Yellow Taxi Parquet et zones] --> ACQ[Acquisition / manifestes SHA-256]
  ACQ --> CLEAN[Nettoyage Spark DataFrame]
  CLEAN --> GRID[Grille zone × heure et zéros vérifiés]
  CLEAN --> RDD[Analyses RDD]
  CLEAN --> SQL[Analyses Spark SQL]
  GRID --> FE[Features causales, historiques réinitialisés par mois]
  FE --> ML[MLlib Colab CPU : Train / Validation / Test]
  ML --> EVAL[8E : modèle sélectionné, prédictions et métriques]
  CLEAN --> OD[Export OD octobre 2026]
  OD --> GX[GraphX Scala : sommets, arêtes, PageRank, composantes]
  CLEAN --> REPLAY[Rejeu historique 1 octobre 2026]
  REPLAY --> SS[Structured Streaming local et checkpoint]
  SS --> SE[7D : micro-batches, snapshots, contrôle batch]
  GRID --> API[FastAPI / PyArrow]
  EVAL --> API
  GX --> API
  SE --> API
  API --> UI[React / Vite : 5 pages]
  TLC --> GEO[GeoJSON TLC WGS84 local]
  GEO --> API
  GEO --> UI
```

GraphX et Structured Streaming partent des trajets nettoyés ; ils ne dépendent pas des résultats du ML. Les résultats RDD et SQL documentent l'analyse, mais ne sont pas des dépendances de chaque requête du dashboard.

## Responsabilités et contrats

| Élément | Entrée | Sortie et responsabilité |
|---|---|---|
| `scripts/` et `notebooks/` | Sources TLC et paramètres figés | Préparation, expériences et contrôles hors requête HTTP |
| `data/processed/hourly_demand_2026_seasons_v1.parquet` | Quatre mois nettoyés | Demande par zone/heure, zéro explicite dans une grille complète |
| `data/processed/step8e_v1/` | Features 8C et expérience 8D | Prédictions et métriques du modèle final, sans nouveau fit |
| `data/processed/graph/2026-10/` | OD octobre nettoyé | 263 sommets, 37 135 relations orientées ; arcs entre centroïdes, pas trajets GPS |
| `data/streaming_replay/monitor_exports/` | Rejeu local 7D | 24 snapshots et preuve de concordance batch/streaming |
| `backend/app/core/config.py` | Racine déduite de `__file__` | Chemins relatifs au projet et sélection explicite des exports GraphX |
| `backend/app/api/`, `backend/app/services/` | Paramètres HTTP et artefacts | Validation, lecture PyArrow, agrégations légères, cache en mémoire |
| `frontend/src/` | API et GeoJSON local | Overview, Demand Analytics, Mobility Network, AI Forecasting, Streaming Monitor ; cartes MapLibre/deck.gl et repli 2D |

Le cache Python est borné par entrée (`lru_cache`) et ne s'invalide qu'au redémarrage du serveur. Cela convient aux artefacts figés ; après remplacement contrôlé d'un export, redémarrer FastAPI. La requête Demand Analytics multi-mois bénéficie d'un cache de 16 combinaisons de filtres. Les assets cartographiques locaux restent nécessaires si les tuiles externes échouent.

## Environnement observé

Python local attendu 3.11.9 dans `.venv`, Java 17 et Scala 2.13.18. Le notebook Colab 8D exécuté documente Python 3.13.18, Java 21 et Spark 4.2.1 ; cette différence d'environnement est une limite de reproductibilité binaire, même si les prédictions exportées et leurs métriques ont été vérifiées. Le dashboard ne charge pas les trajets bruts. La machine cible a 8 Go de RAM et une GTX 1050 Ti ; aucune hypothèse de cluster distribué.

Voir [la traçabilité](final_data_lineage.md), [le guide d'exécution](project_execution_guide.md) et [le rapport 10A](step10A_final_validation_report.md).
