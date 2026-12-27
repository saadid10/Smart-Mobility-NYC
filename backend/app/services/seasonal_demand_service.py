"""Read-only 9A analytics from the validated 8C hourly grid."""

from collections import defaultdict
from datetime import date
from functools import lru_cache
from time import perf_counter

import pyarrow.dataset as ds

from app.core.config import NYC_TIMEZONE, SEASONAL_HOURLY_DATASET, SEASONAL_MANIFEST
from app.services.parquet_service import zone_references

MONTHS = (1, 4, 7, 10)
COLUMNS = ('PULocationID', 'pickup_date', 'hour', 'pickup_count', 'Borough', 'Zone')


@lru_cache(maxsize=16)
def seasonal_analytics(month: int | None = None, borough: str | None = None,
                       zone_id: int | None = None, start_date: date | None = None,
                       end_date: date | None = None, hour: int | None = None) -> dict:
    """Scan selected monthly partitions sequentially; cache 16 immutable filter results per process.

    The validated export is immutable during a server run; restart clears this cache.
    """
    if not SEASONAL_MANIFEST.is_file():
        raise FileNotFoundError(SEASONAL_MANIFEST)
    started = perf_counter()
    selected = (month,) if month is not None else MONTHS
    daily = defaultdict(int)
    hourly = defaultdict(int)
    monthly = defaultdict(int)
    heatmap = defaultdict(int)
    heatmap_observed = set()
    zones = defaultdict(int)
    boroughs = defaultdict(int)
    zone_info = {}
    borough_zones = defaultdict(set)
    day_kind = defaultdict(int)
    day_kind_dates = defaultdict(set)
    rows = 0
    zero_rows = 0
    selected_dates = set()
    for number in selected:
        partition = SEASONAL_HOURLY_DATASET / 'year=2026' / f'month={number}'
        if not partition.is_dir():
            raise FileNotFoundError(partition)
        dataset = ds.dataset(partition, format='parquet', exclude_invalid_files=True)
        missing = set(COLUMNS) - set(dataset.schema.names)
        if missing:
            raise ValueError(f'{partition} missing columns: {sorted(missing)}')
        for batch in dataset.to_batches(columns=list(COLUMNS), batch_size=32768):
            columns = [batch.column(i).to_pylist() for i in range(len(COLUMNS))]
            for location, day, local_hour, count, row_borough, name in zip(*columns):
                if start_date is not None and day < start_date or end_date is not None and day > end_date:
                    continue
                if borough is not None and row_borough != borough or zone_id is not None and location != zone_id:
                    continue
                if hour is not None and local_hour != hour:
                    continue
                count = int(count)
                rows += 1
                zero_rows += count == 0
                selected_dates.add(day)
                daily[day.isoformat()] += count
                hourly[int(local_hour)] += count
                key = f'2026-{number:02d}'
                monthly[key] += count
                weekday = day.weekday()  # Monday = 0
                heatmap[(weekday, int(local_hour))] += count
                heatmap_observed.add((weekday, int(local_hour)))
                zones[int(location)] += count
                boroughs[row_borough] += count
                zone_info[int(location)] = (name, row_borough)
                borough_zones[row_borough].add(int(location))
                kind = 'weekend' if weekday >= 5 else 'weekday'
                day_kind[kind] += count
                day_kind_dates[kind].add(day)
    total = sum(monthly.values())
    zone_items = [dict(location_id=location, name=zone_info[location][0],
                       borough=zone_info[location][1], pickups=count,
                       status='zero' if count == 0 else 'available')
                  for location, count in zones.items()]
    zone_items.sort(key=lambda item: (-item['pickups'], item['location_id']))
    month_items = []
    for number in selected:
        key = f'2026-{number:02d}'
        days = sum(day.year == 2026 and day.month == number for day in selected_dates)
        month_items.append(dict(month=key, pickups=monthly[key], days=days,
                                daily_average=monthly[key] / days if days else None))
    references = zone_references()
    return {
        'scope': {'months': [f'2026-{n:02d}' for n in selected],
                  'start_date': start_date.isoformat() if start_date else None,
                  'end_date': end_date.isoformat() if end_date else None,
                  'borough': borough, 'zone_id': zone_id, 'hour': hour,
                  'timezone': NYC_TIMEZONE, 'coverage': 'four selected, nonconsecutive months'},
        'source': {'dataset': 'data/processed/hourly_demand_2026_seasons_v1.parquet',
                   'manifest': 'data/processed/step8c_manifest_v1.json',
                   'unit': 'eligible geographic pickups'},
        'kpi': {'total_pickups': total, 'zone_hours': rows, 'geographic_zones': len(zones),
                'zero_demand_zone_hours': zero_rows, 'observed_days': len(selected_dates),
                'daily_average': total / len(selected_dates) if selected_dates else None},
        'daily': [{'date': key, 'pickups': value} for key, value in sorted(daily.items())],
        'hourly': [{'hour': key, 'pickups': hourly[key]} for key in range(24) if hour is None or key == hour],
        'months': month_items,
        'heatmap': [{'weekday': day, 'hour': h,
                     'pickups': heatmap[(day, h)] if (day, h) in heatmap_observed else None}
                    for day in range(7) for h in range(24) if hour is None or h == hour],
        'zone_demand': zone_items,
        'top_zones': zone_items[:10],
        'borough_demand': [dict(borough=key, pickups=value, zones=len(borough_zones[key]))
                           for key, value in sorted(boroughs.items(), key=lambda pair: -pair[1])],
        'day_type': [{'type': kind, 'pickups': day_kind[kind], 'days': len(day_kind_dates[kind]),
                      'daily_average': day_kind[kind] / len(day_kind_dates[kind]) if day_kind_dates[kind] else None}
                     for kind in ('weekday', 'weekend')],
        'map': [{'location_id': item['location_id'], 'pickups': item['pickups'],
                 'status': item['status'], 'name': references[item['location_id']]['Zone']}
                for item in zone_items],
        'elapsed_ms': round((perf_counter() - started) * 1000, 1),
    }
