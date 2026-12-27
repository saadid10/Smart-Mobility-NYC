from collections import defaultdict
from datetime import date
from functools import lru_cache
from math import sqrt

from app.schemas.dashboard import (BoroughDemand, ForecastMetrics, ForecastPoint,
                                   HourlyDemand, OverviewKpi, OverviewResponse, PeakHour,
                                   Period, TopZone, ZoneDemand)
from app.services.parquet_service import demand_rows, forecast_rows, local_hour


@lru_cache(maxsize=64)
def aggregate_demand(start: date, end: date, borough: str | None, zone_id: int | None,
                     hour: int | None):
    first, last = start.toordinal(), end.toordinal()
    hours = [0] * 24
    zones: dict[int, ZoneDemand] = {}
    boroughs: dict[str, int] = defaultdict(int)
    for row in demand_rows():
        if not first <= row.date_ordinal <= last:
            continue
        if borough is not None and row.borough != borough:
            continue
        if zone_id is not None and row.location_id != zone_id:
            continue
        if hour is not None and row.hour != hour:
            continue
        hours[row.hour] += row.pickups
        boroughs[row.borough] += row.pickups
        zone = zones.get(row.location_id)
        if zone is None:
            zones[row.location_id] = ZoneDemand(location_id=row.location_id, name=row.name,
                                               borough=row.borough, pickups=row.pickups,
                                               status='available' if row.pickups else 'zero')
        else:
            zone.pickups += row.pickups
            zone.status = 'available' if zone.pickups else 'zero'
    ordered = sorted(zones.values(), key=lambda item: (-item.pickups, item.location_id))
    top = [TopZone(rank=index, **zone.model_dump()) for index, zone in enumerate(ordered[:10], 1)]
    by_borough = [BoroughDemand(borough=name, pickups=count,
                                zones=sum(item.borough == name for item in zones.values()))
                  for name, count in sorted(boroughs.items(), key=lambda pair: -pair[1])]
    peak_value = max(hours)
    peak = PeakHour(hour=hours.index(peak_value), pickups=peak_value) if peak_value > 0 else None
    return sum(hours), len(zones), peak, [HourlyDemand(hour=i, pickups=value) for i, value in enumerate(hours)], ordered, top, by_borough


@lru_cache(maxsize=4)
def forecast_metrics(split: str) -> ForecastMetrics:
    records = [row for row in forecast_rows() if row.split == split]
    if not records:
        raise ValueError(f'No saved predictions for split {split}')
    count = len(records)
    actual_mean = sum(row.actual for row in records) / count
    absolute_error = sum(abs(row.actual - row.predicted) for row in records)
    squared_error = sum((row.actual - row.predicted) ** 2 for row in records)
    actual_variance = sum((row.actual - actual_mean) ** 2 for row in records)
    first = min(records, key=lambda row: (row.date_ordinal, row.hour))
    last = max(records, key=lambda row: (row.date_ordinal, row.hour))
    return ForecastMetrics(model=records[0].model, split=split, mae=absolute_error / count,
                           rmse=sqrt(squared_error / count),
                           r2=1 - squared_error / actual_variance if actual_variance else None,
                           count=count, start_local_hour=local_hour(first.date_ordinal, first.hour),
                           end_local_hour=local_hour(last.date_ordinal, last.hour))


def forecast_series(split: str, start: date | None, end: date | None,
                    borough: str | None, zone_id: int | None) -> list[ForecastPoint]:
    first = start.toordinal() if start else None
    last = end.toordinal() if end else None
    grouped: dict[tuple[int, int], list[float]] = defaultdict(lambda: [0, 0.0])
    for row in forecast_rows():
        if row.split != split or first is not None and row.date_ordinal < first or last is not None and row.date_ordinal > last:
            continue
        if borough is not None and row.borough != borough or zone_id is not None and row.location_id != zone_id:
            continue
        item = grouped[(row.date_ordinal, row.hour)]
        item[0] += row.actual
        item[1] += row.predicted
    return [ForecastPoint(local_hour=local_hour(day, hour), actual=int(values[0]),
                          predicted=round(values[1], 2))
            for (day, hour), values in sorted(grouped.items())]


def overview(start: date, end: date, borough: str | None = None,
             zone_id: int | None = None, hour: int | None = None) -> OverviewResponse:
    total, zone_count, peak, hourly, by_zone, top, by_borough = aggregate_demand(start, end, borough, zone_id, hour)
    period = Period(start_date=start, end_date=end, borough=borough, zone_id=zone_id, hour=hour)
    model = forecast_metrics('test')
    kpi = OverviewKpi(total_pickups=total, geographic_zones=zone_count,
                      peak_demand_hour=peak, model_r2=model.r2, period=period)
    return OverviewResponse(period=period, kpi=kpi, hourly_demand=hourly, top_zones=top,
                            zone_demand=by_zone, borough_demand=by_borough, forecast=model)
