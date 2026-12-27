# Smart Mobility — FastAPI (API-1)

## Étape 9B : Mobility Network (GraphX, octobre 2026)

Les routes `GET /api/graph/*` lisent uniquement les exports validés 6B/6C d'octobre 2026 avec PyArrow. Elles ne calculent ni Spark ni GraphX. La réponse inclut `source.period=2026-10` et l'origine des deux runs.

| Route | Contenu |
| --- | --- |
| `/api/graph/summary` | 263 sommets, 37 135 arêtes, 4 337 309 trajets, boucles et composantes |
| `/api/graph/vertices?sort=pagerank&limit=20` | Métriques par sommet, coordonnées, degrés et volumes distincts |
| `/api/graph/vertices/{zone_id}` | Détail d'un sommet, y compris les isolés |
| `/api/graph/edges?zone_id=132&direction=in&top_n=20&offset=0` | Flux OD classés, pagination et coordonnées pour la carte ; au plus 100 par réponse |
| `/api/graph/vertices/{zone_id}/flows` | Alias de consultation des flux entrants ou sortants d'une zone |
| `/api/graph/corridors?top_n=20` | Top 20 global 6C, orienté et sans boucles |
| `/api/graph/pagerank?top_n=10` | PageRank topologique, non pondéré par les volumes |
| `/api/graph/components` | Six composantes faibles et cinq isolés |

Les boucles sont conservées dans les volumes et indiquées séparément, mais exclues des lignes interzones. `top_n` limite la taille des réponses ; `offset` permet de parcourir les autres connexions sans envoyer les 37 135 arêtes à la carte. Les filtres ne recalculent aucune mesure GraphX globale.

## Étape 9A : Demand Analytics

`GET /api/demand/analytics` sert janvier, avril, juillet et octobre 2026 depuis `data/processed/hourly_demand_2026_seasons_v1.parquet`. Paramètres optionnels : `month=all|2026-01|2026-04|2026-07|2026-10`, `borough`, `zone_id` (1–263), `start_date`, `end_date` et `hour` (0–23). La réponse fournit `scope`, `source`, `elapsed_ms`, les KPI, les séries quotidiennes et horaires, la comparaison mensuelle avec moyennes par jour observé, la heatmap, les classements, la comparaison ouvrables/week-end et les valeurs de la carte. Les mois absents renvoient un résultat vide ; les zéros observés conservent leurs lignes. Le fuseau de référence est `America/New_York`.

Le service 9A projette six colonnes Parquet et parcourt les partitions mensuelles séquentiellement avec PyArrow. Il ne lit pas les 15 millions de trajets et ne démarre pas Spark. Les huit fichiers Parquet sont vérifiés contre les tailles et SHA-256 du manifeste 8C dans `tests/test_seasonal_analytics.py`. Les anciennes routes ci-dessous restent limitées à octobre.

Read-only API for October 2026 NYC Yellow Taxi aggregates and saved GBT prediction results. It reads the `part-*.parquet` datasets with PyArrow. It does not start Spark, load the cleaned trip table, or run inference.

## Windows setup

Use a working 64-bit Python 3.11 interpreter. The Microsoft Store `py` aliases in this Codex environment were inaccessible, so verification used a temporary official Python 3.11.9 embeddable interpreter with the already installed packages. For a regular local setup:

```powershell
cd backend
& 'C:\Path\To\Python311\python.exe' -m venv .venv
.\.venv\Scripts\python.exe -m pip install -r requirements.txt
.\.venv\Scripts\python.exe -m uvicorn app.main:app --host 127.0.0.1 --port 8000
```

Open <http://127.0.0.1:8000/docs> for OpenAPI. Run tests with `.\.venv\Scripts\python.exe -m pytest -q tests`.

## Endpoints

| Endpoint | Data |
| --- | --- |
| `GET /api/health` | Source availability, no dataset load |
| `GET /api/overview` | Composite Overview response for one historical filter |
| `GET /api/overview/kpis` | Historical pickup KPIs plus global Test R² |
| `GET /api/demand/hourly` | Totals by 24 local hours of day |
| `GET /api/demand/by-zone` | Zone totals including true zero demand |
| `GET /api/demand/by-borough` | Borough totals and zone counts |
| `GET /api/demand/top-zones` | Ranked top 10 within the selected scope |
| `GET /api/zones` and `/api/zones/{zone_id}` | TLC metadata and selected-period detail |
| `GET /api/forecasts/metrics?split=test` | Metrics recomputed from saved Validation or Test rows |
| `GET /api/forecasts/series?split=test` | Saved actual/predicted totals by local calendar hour, within one split |

Demand endpoints accept `start_date`, `end_date`, `borough`, `zone_id`, and `hour` where applicable. Valid demand dates are 2026-10-01 through 2026-10-31 inclusive. Forecast endpoints keep Validation and Test separate. CORS permits only local Vite origins on port 5173.

## Time and units

The Parquet `pickup_hour` timestamp read by PyArrow is one hour earlier than the accompanying Spark calendar fields on inspected October boundary samples. This API uses `pickup_date` and `hour` as the authoritative **NYC local wall-clock calendar fields**. It does not serialize or silently shift `pickup_hour`. Dates filter inclusive calendar days. Hourly demand is a sum of pickups over those days for each hour of day. Saved forecast series groups prediction rows by the same local calendar fields and stays within its declared split.

MAE, RMSE, and R² are recomputed from `ml_predictions.parquet`. The exported predictions are rounded to two decimals; the Test MAE is about 4.859 from that export, while the documented pre-rounding MAE is 4.858. The Test R² is global and independent of Overview demand filters.

## Performance and integrity

`hourly_demand.parquet` (195,672 zone-hour rows) and `ml_predictions.parquet` (45,499 rows) are read lazily with selected columns and cached in process. Aggregations are cached for recent filter combinations. The 4.36-million-row cleaned trip dataset and saved ML model are not loaded. The GeoJSON is read only for zone metadata. Tests verify the 263 × 744 grid, unique zone-hour keys, 4,359,650 pickups, sum consistency, date filters, zero versus missing demand, and saved prediction metrics.

## Step 9D: historical Streaming Monitor

These read-only endpoints use the versioned `data/streaming_replay/monitor_exports/step7D_20261215T143653Z_938c2ad4` JSON export. The 5.8 MB frames file is read once and cached in process; responses return compact batch or zone aggregates. HTTP requests never start Spark or read individual trips.

| Endpoint | Saved result |
| --- | --- |
| `GET /api/streaming/summary` | Historical scope, validated final counters and source |
| `GET /api/streaming/batches` | 24 ordered batch records, commit state, measured Spark trigger duration and throughput |
| `GET /api/streaming/batches/{batch_id}` | One batch plus geographic counts for its hour |
| `GET /api/streaming/timeline` | 24 historical hours and restart boundary |
| `GET /api/streaming/zones?batch_id=0&scope=batch` | Current-hour TLC zone counts; use `scope=cumulative` for the saved cumulative state |
| `GET /api/streaming/zones/{zone_id}/series` | 24 recorded hourly and cumulative counts for one geographic zone |
| `GET /api/streaming/recovery` | Controlled stop, checkpoint restart and commit/offset audit |
| `GET /api/streaming/consistency` | Independent batch versus streaming equality and conservation audit |

All `historical_hour` values refer to the New York civil hour on 1 October 2026. `committed_utc` and measured trigger duration describe the historical Spark execution. The browser replay speed is separate. The documented restart followed a controlled stop, not an abrupt failure.
