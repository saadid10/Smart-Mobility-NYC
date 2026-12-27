# Smart Mobility — Overview frontend

React + TypeScript + Vite frontend for the October 2026 New York Yellow Taxi dataset. Only the Overview page is implemented.

## Start on Windows

Start FastAPI first, following `../backend/README.md`. Then:

```powershell
cd frontend
npm.cmd install
Copy-Item .env.example .env
npm.cmd run dev -- --host 127.0.0.1
```

Open <http://127.0.0.1:5173/>. `VITE_API_BASE_URL` defaults to `http://127.0.0.1:8000` if `.env` is absent. Run `npm.cmd run lint` and `npm.cmd run build` for checks.

## Real data flow

- `src/services/dashboardService.ts` calls FastAPI `/api/overview` with calendar dates, borough, and selected TLC zone. HTTP failures appear in the UI with Retry; fixtures are never used as a silent fallback.
- `src/hooks/useOverview.ts` aborts obsolete requests when filters change quickly and hides values from an earlier filter while the new request is pending.
- `src/components/charts/DemandChart.tsx` shows all 24 local hours of day, summed over the selected dates. These bars are aggregate hourly totals, not a continuous single-day series.
- `src/components/maps/DemandMap.tsx` joins API pickup totals to real TLC GeoJSON features by `LocationID` using MapLibre feature state. It distinguishes positive demand, zero demand, missing data, and zones outside the selected scope. The geometry is the local copy in `public/taxi_zones_4326.geojson`; the original in `../data/processed/` is unchanged.
- The ML panel shows metrics recomputed by FastAPI from the saved Test prediction export. Its R² does not change with historical demand filters. The saved export is rounded to two decimals, so its MAE rounds to 4.859 rather than the 4.858 pre-rounding metric documented in `../docs/consolidation_step5.md`.
- `src/data/overview.fixture.ts` is retained only as an explicitly labelled UI-1 archive and is not imported by the production data service.

## Structure

- `src/pages/OverviewPage.tsx`: page composition, filters, KPI, ranked zones, and borough distribution.
- `src/components/layout/`: navigation and shell.
- `src/components/charts/`: Recharts hourly profile.
- `src/components/maps/`: MapLibre map and choropleth.
- `src/components/ui/`: local shadcn-style Button and Badge primitives.
- `src/types/dashboard.ts`: typed view contracts for historical demand and saved forecasts.
- `src/services/dashboardService.ts`: HTTP access and API response mapping.
- `src/hooks/useOverview.ts`: request cancellation, loading, error, and retry state.

## Basemap

The map uses the public [OpenFreeMap Dark style](https://openfreemap.org/quick_start/) with MapLibre attribution visible. [OpenFreeMap terms](https://openfreemap.org/tos/) govern external tiles. MapLibre's worker is bundled through Vite's `?worker&url` import. If the style is unavailable, a local dark background keeps the TLC boundaries interactive. If the local GeoJSON is unavailable, the external basemap remains interactive and reports the missing geometry.
