import json
from dataclasses import dataclass
from datetime import date
from functools import lru_cache

import pyarrow.dataset as ds

from app.core.config import FORECAST_DATASET, HOURLY_DATASET, ZONE_GEOJSON


@dataclass(frozen=True, slots=True)
class DemandRow:
    location_id: int
    date_ordinal: int
    hour: int
    pickups: int
    borough: str
    name: str


@dataclass(frozen=True, slots=True)
class ForecastRow:
    split: str
    model: str
    location_id: int
    borough: str
    date_ordinal: int
    hour: int
    actual: int
    predicted: float


def _rows(path, columns):
    dataset = ds.dataset(path, format='parquet')
    missing = set(columns) - set(dataset.schema.names)
    if missing:
        raise ValueError(f'{path.name} is missing columns: {sorted(missing)}')
    table = dataset.to_table(columns=list(columns))
    return zip(*(table.column(name).to_pylist() for name in columns))


@lru_cache(maxsize=1)
def demand_rows() -> tuple[DemandRow, ...]:
    columns = ('PULocationID', 'pickup_date', 'hour', 'pickup_count', 'Borough', 'Zone')
    return tuple(DemandRow(int(zone), day.toordinal(), int(hour), int(count), borough, name)
                 for zone, day, hour, count, borough, name in _rows(HOURLY_DATASET, columns))


@lru_cache(maxsize=1)
def forecast_rows() -> tuple[ForecastRow, ...]:
    columns = ('split', 'model_name', 'PULocationID', 'Borough', 'pickup_date', 'hour',
               'actual_pickup_count', 'pred_best_model')
    return tuple(ForecastRow(split, model, int(zone), borough, day.toordinal(), int(hour),
                             int(actual), float(predicted))
                 for split, model, zone, borough, day, hour, actual, predicted
                 in _rows(FORECAST_DATASET, columns)
                 if day is not None and actual is not None and predicted is not None)


@lru_cache(maxsize=1)
def zone_references() -> dict[int, dict]:
    with ZONE_GEOJSON.open(encoding='utf-8') as file:
        geojson = json.load(file)
    if geojson.get('type') != 'FeatureCollection':
        raise ValueError('TLC GeoJSON must be a FeatureCollection')
    return {int(feature['properties']['LocationID']): feature['properties']
            for feature in geojson['features']}


def local_hour(ordinal: int, hour: int) -> str:
    return f'{date.fromordinal(ordinal).isoformat()}T{hour:02d}:00:00'
