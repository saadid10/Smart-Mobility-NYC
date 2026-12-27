from datetime import date
from typing import Annotated, Literal

from fastapi import APIRouter, Depends, HTTPException, Path, Query

from app.core.config import FORECAST_DATASET, HOURLY_DATASET, SEASONAL_HOURLY_DATASET, ZONE_GEOJSON
from app.schemas.dashboard import (Borough, BoroughDemand, DemandListResponse,
                                   ForecastMetrics, ForecastPoint, HourlyDemand,
                                   OverviewKpi, OverviewResponse, Period, TopZone,
                                   ZoneDemand, ZoneDetails, ZoneReference)
from app.services.analytics_service import forecast_metrics, forecast_series, overview
from app.services.parquet_service import demand_rows, zone_references
from app.services.seasonal_demand_service import MONTHS, seasonal_analytics

router = APIRouter()
FIRST_DAY = date(2026, 10, 1)
LAST_DAY = date(2026, 10, 31)


class DemandFilters:
    def __init__(self, start_date: date = Query(FIRST_DAY), end_date: date = Query(LAST_DAY),
                 borough: Borough | None = Query(None), zone_id: int | None = Query(None, ge=1, le=265),
                 hour: int | None = Query(None, ge=0, le=23)):
        if not FIRST_DAY <= start_date <= end_date <= LAST_DAY:
            raise HTTPException(status_code=422, detail='Date range must be within 2026-10-01 through 2026-10-31, with start_date <= end_date')
        self.start_date, self.end_date = start_date, end_date
        self.borough, self.zone_id, self.hour = borough, zone_id, hour

    def overview(self) -> OverviewResponse:
        return overview(self.start_date, self.end_date, self.borough, self.zone_id, self.hour)


Filters = Annotated[DemandFilters, Depends()]


@router.get('/health')
def health():
    files = {'hourly_demand': HOURLY_DATASET.exists(), 'ml_predictions': FORECAST_DATASET.exists(),
             'tlc_geojson': ZONE_GEOJSON.exists(), 'seasonal_hourly_demand': SEASONAL_HOURLY_DATASET.exists()}
    return {'status': 'ok' if all(files.values()) else 'degraded', 'files': files,
            'spark_initialized': False}


@router.get('/demand/analytics', summary='9A analytics for the four selected 2026 months')
def get_seasonal_analytics(month: Literal['all', '2026-01', '2026-04', '2026-07', '2026-10'] = Query('all'),
                           borough: Borough | None = Query(None),
                           zone_id: int | None = Query(None, ge=1, le=263),
                           start_date: date | None = Query(None), end_date: date | None = Query(None),
                           hour: int | None = Query(None, ge=0, le=23)):
    """Pickups, daily/hourly profiles, rankings and map values from the 8C grid."""
    if start_date and end_date and start_date > end_date:
        raise HTTPException(status_code=422, detail='start_date must not exceed end_date')
    if start_date and start_date.year != 2026 or end_date and end_date.year != 2026:
        raise HTTPException(status_code=422, detail='Dates must be in 2026')
    number = None if month == 'all' else int(month[-2:])
    assert number is None or number in MONTHS
    if zone_id is not None:
        props = zone_references().get(zone_id)
        if props is None or props.get('is_special_zone'):
            raise HTTPException(status_code=422, detail='zone_id must be a geographic TLC zone')
    return seasonal_analytics(number, borough, zone_id, start_date, end_date, hour)


@router.get('/overview', response_model=OverviewResponse)
def get_overview(filters: Filters):
    return filters.overview()


@router.get('/overview/kpis', response_model=OverviewKpi)
def get_kpis(filters: Filters):
    return filters.overview().kpi


@router.get('/demand/hourly', response_model=DemandListResponse[HourlyDemand])
def get_hourly(filters: Filters):
    data = filters.overview()
    return DemandListResponse(period=data.period, granularity='local hour of day, summed across selected dates',
                              items=data.hourly_demand)


@router.get('/demand/by-zone', response_model=DemandListResponse[ZoneDemand])
def get_by_zone(filters: Filters):
    data = filters.overview()
    return DemandListResponse(period=data.period, granularity='TLC pickup zone, selected dates and hours',
                              items=data.zone_demand)


@router.get('/demand/by-borough', response_model=DemandListResponse[BoroughDemand])
def get_by_borough(filters: Filters):
    data = filters.overview()
    return DemandListResponse(period=data.period, granularity='borough, selected dates and hours',
                              items=data.borough_demand)


@router.get('/demand/top-zones', response_model=DemandListResponse[TopZone])
def get_top_zones(filters: Filters):
    data = filters.overview()
    return DemandListResponse(period=data.period, granularity='TLC pickup zone rank, selected dates and hours',
                              items=data.top_zones)


@router.get('/zones', response_model=list[ZoneReference])
def get_zones():
    in_grid = {row.location_id for row in demand_rows()}
    return [ZoneReference(location_id=zone_id, name=props['Zone'], borough=props['Borough'],
                          area_km2=props.get('area_km2'), has_demand_grid=zone_id in in_grid)
            for zone_id, props in sorted(zone_references().items())]


@router.get('/zones/{zone_id}', response_model=ZoneDetails)
def get_zone(zone_id: Annotated[int, Path(ge=1, le=265)],
             start_date: date = Query(FIRST_DAY), end_date: date = Query(LAST_DAY)):
    if not FIRST_DAY <= start_date <= end_date <= LAST_DAY:
        raise HTTPException(status_code=422, detail='Date range must be within October 2026')
    props = zone_references().get(zone_id)
    if props is None:
        raise HTTPException(status_code=404, detail='Unknown TLC zone')
    in_grid = {row.location_id for row in demand_rows()}
    data = overview(start_date, end_date, zone_id=zone_id)
    pickups = data.kpi.total_pickups if zone_id in in_grid else None
    status = 'missing' if pickups is None else 'zero' if pickups == 0 else 'available'
    return ZoneDetails(location_id=zone_id, name=props['Zone'], borough=props['Borough'],
                       area_km2=props.get('area_km2'), has_demand_grid=zone_id in in_grid,
                       pickups=pickups, status=status, period=data.period)


@router.get('/forecasts/metrics', response_model=ForecastMetrics)
def get_forecast_metrics(split: Literal['val', 'test'] = Query('test')):
    return forecast_metrics(split)


@router.get('/forecasts/series', response_model=DemandListResponse[ForecastPoint])
def get_forecast_series(split: Literal['val', 'test'] = Query('test'),
                        start_date: date | None = Query(None), end_date: date | None = Query(None),
                        borough: Borough | None = Query(None), zone_id: int | None = Query(None, ge=1, le=265)):
    start = start_date or FIRST_DAY
    end = end_date or LAST_DAY
    if not FIRST_DAY <= start <= end <= LAST_DAY:
        raise HTTPException(status_code=422, detail='Date range must be within October 2026')
    return DemandListResponse(period=Period(start_date=start, end_date=end, borough=borough, zone_id=zone_id),
                              unit='pickups per local hour across selected prediction rows',
                              granularity=f'local calendar hour, {split} split only',
                              items=forecast_series(split, start, end, borough, zone_id))
