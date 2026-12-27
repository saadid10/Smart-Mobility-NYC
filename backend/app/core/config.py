from pathlib import Path

PROJECT_ROOT = Path(__file__).resolve().parents[3]
PROCESSED = PROJECT_ROOT / 'data' / 'processed'
HOURLY_DATASET = PROCESSED / 'hourly_demand.parquet'
SEASONAL_HOURLY_DATASET = PROCESSED / 'hourly_demand_2026_seasons_v1.parquet'
SEASONAL_MANIFEST = PROCESSED / 'step8c_manifest_v1.json'
FORECAST_DATASET = PROCESSED / 'ml_predictions.parquet'
ZONE_GEOJSON = PROCESSED / 'taxi_zones_4326.geojson'
NYC_TIMEZONE = 'America/New_York'
GRAPH_ROOT = PROCESSED / 'graph' / '2026-10'
GRAPH_EXPORT = GRAPH_ROOT / '20261214T195654Z-a41f309d'
GRAPH_ANALYSIS = GRAPH_ROOT / 'analysis-20261214T200618Z-38fc67fa'
