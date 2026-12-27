# Step 9C.1 — 3D geospatial review

## Scope and data integrity

AI Forecasting now places a large TLC map directly after the filters and KPI row. It uses the 263 polygons in `frontend/public/taxi_zones_4326.geojson` and the existing FastAPI analysis of the frozen `data/processed/step8e_v1/` predictions. The selected model remains `jan_apr_LR`; the default view is the July 20–31, 2026 test. Raw and zero-clipped predictions remain separate. No saved ML result, Spark output, or GraphX statistic was changed.

The new `/api/ai-forecast/hour-zones` endpoint scans the saved predictions at an exact New York local hour. It returns the same per-zone accumulator used by the existing analysis; it returns 404 when there are no saved rows. The timeline derives available hours from the API series, so it cannot replay unexported future dates. Height is a visual encoding in MapLibre units, never a physical building height. Positive bias means overprediction. All MAE, RMSE, bias and R² values on the page continue to come from row-level accumulators, without averaging per-zone RMSE or R².

## Implementation

- `ForecastMap.tsx`: native MapLibre `fill-extrusion` over TLC polygons, six measures, signed bias palette, selection, hover details, camera reset, zoom/rotation, 2D/3D, fullscreen, opacity and vertical scale. A lazily imported deck.gl `ColumnLayer` provides a centroid-based alternative.
- `NetworkMap.tsx`: deck.gl `ArcLayer` through `MapLibreOverlay`, with real October 2026 GraphX OD endpoints and volumes, elevated cyan-to-violet arcs, variable width, corridor selection, opacity and 2D/3D.
- `DemandMap.tsx`: native MapLibre extrusion by observed pickup total, with a 2D choropleth switch and the existing filters.
- `ZoneSvgFallback.tsx`: shared interactive geographic 2D fallback when WebGL cannot start. The network fallback draws straight OD links between actual centroids. `?fallback2d` forces this mode for review.

MapLibre 6.22 is retained. deck.gl 9.4 `@deck.gl/maplibre` and `@deck.gl/layers` are the only runtime additions. The official [MapLibre integration guide](https://deck.gl/docs/developer-guide/base-maps/using-with-maplibre) explicitly supports MapLibre v6 and `MapLibreOverlay`. The ArcLayer uses a separate canvas to avoid requiring shared WebGL2 context. Forecast columns load only when selected. The native extrusions avoid a deck.gl polygon dependency and artificial hexagon aggregation. Visual direction follows the official [polygon extrusion](https://deck.gl/examples/geojson-layer-polygons), [ArcLayer](https://deck.gl/examples/arc-layer), [ColumnLayer](https://deck.gl/docs/api-reference/layers/column-layer), and [MapLibre fill extrusion](https://maplibre.org/maplibre-gl-js/docs/examples/extrude-polygons-for-3d-indoor-mapping/) examples. The [HexagonLayer example](https://deck.gl/examples/hexagon-layer) was reviewed for camera and lighting only; no hexagonal bins were used.

## Browser evidence

Edge headless with SwiftShader rendered actual vertical polygons and elevated arcs. Captures were inspected visually, including a correction to the Forecast map container after the first capture revealed a blank map. Files:

| Requested view | Capture |
| --- | --- |
| Forecast predicted demand, 3D | [forecast_predicted_3d.png](../artifacts/step9C1/forecast_predicted_3d.png) |
| Forecast RMSE, 3D | [forecast_error_3d.png](../artifacts/step9C1/forecast_error_3d.png) |
| Forecast TLC centroid columns, 3D | [forecast_columns_3d.png](../artifacts/step9C1/forecast_columns_3d.png) |
| Forecast zone and history | [forecast_zone_series_full.png](../artifacts/step9C1/forecast_zone_series_full.png) |
| Network 3D arcs | [network_arcs_3d.png](../artifacts/step9C1/network_arcs_3d.png) |
| Demand 3D extrusions, July | [demand_3d.png](../artifacts/step9C1/demand_3d.png) |
| Mobile Forecast | [mobile_forecast.png](../artifacts/step9C1/mobile_forecast.png) |
| Forced 2D fallback | [fallback_2d.png](../artifacts/step9C1/fallback_2d.png) |

The machine's Python venv points to a removed WindowsApps Python 3.11 executable. Therefore the visual harness in `frontend/tests/visual_validation.mjs` intercepts API calls in Edge and reads **real saved Parquet exports** locally through `hyparquet`; it computes the displayed forecast and July demand aggregates from those rows. Graph endpoints and trip counts come from the saved GraphX Parquet exports. This validates map rendering and page wiring under those fixture responses, not a live FastAPI-to-browser integration. The fixture's residual histogram is empty, so that lower analysis panel is not visually validated by these captures. External map tiles intermittently failed in headless Edge; local TLC polygons, extrusions and arcs remained visible. On a normal networked browser, the dark road basemap should also appear.

## Verification and remaining checks

Frontend `npm test`: 11 passing. `npm run lint`: passes without warnings. `npm run build`: passes. A new backend test covers the exact-hour endpoint, but backend tests could not start because `.venv/pyvenv.cfg` references the unavailable WindowsApps Python 3.11 executable, and the separate Python 3.13 installation lacks its standard `encodings` module. No backend result is claimed from that environment.

For final visual acceptance, start FastAPI with a working Python environment (`backend/README.md`), run the frontend, and open `#/forecasting`, `#/network`, and `#/demand` in normal Edge with hardware acceleration. Confirm a tilted view has visible vertical walls on TLC zones and raised curved OD arcs; switch each map to 2D and back, rotate/zoom, select a zone, and scrub the Forecast timeline. Try `?fallback2d#/forecasting` to inspect the WebGL-independent map. Restore a working Python environment and run `python -m pytest backend/tests/test_forecast_api.py backend/tests/test_seasonal_analytics.py` before acceptance.
