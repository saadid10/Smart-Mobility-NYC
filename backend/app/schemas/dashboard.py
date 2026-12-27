from datetime import date
from typing import Generic, Literal, TypeVar

from pydantic import BaseModel, Field

Borough = Literal['Manhattan', 'Queens', 'Brooklyn', 'Bronx', 'Staten Island', 'EWR']
DemandStatus = Literal['available', 'zero', 'missing']


class Period(BaseModel):
    start_date: date
    end_date: date
    timezone: str = 'America/New_York'
    geographic_scope: str = 'NYC geographic pickups, excluding special TLC zones 264 and 265'
    borough: str | None = None
    zone_id: int | None = None
    hour: int | None = None


class PeakHour(BaseModel):
    hour: int = Field(ge=0, le=23)
    pickups: int = Field(ge=0)


class OverviewKpi(BaseModel):
    total_pickups: int = Field(ge=0)
    geographic_zones: int = Field(ge=0)
    peak_demand_hour: PeakHour | None
    model_r2: float | None
    model_r2_scope: str = 'GBT held-out Test; independent of historical demand filters'
    period: Period


class HourlyDemand(BaseModel):
    hour: int = Field(ge=0, le=23)
    pickups: int = Field(ge=0)


Item = TypeVar('Item')


class DemandListResponse(BaseModel, Generic[Item]):
    period: Period
    unit: str = 'pickups'
    granularity: str
    items: list[Item]


class ZoneDemand(BaseModel):
    location_id: int
    name: str
    borough: str
    pickups: int = Field(ge=0)
    status: DemandStatus


class TopZone(ZoneDemand):
    rank: int = Field(ge=1)


class BoroughDemand(BaseModel):
    borough: str
    pickups: int = Field(ge=0)
    zones: int = Field(ge=0)


class ForecastMetrics(BaseModel):
    model: str
    split: Literal['val', 'test']
    mae: float
    rmse: float
    r2: float | None
    count: int
    start_local_hour: str
    end_local_hour: str
    timezone: str = 'America/New_York'
    units: str = 'pickups per zone-hour'
    precision_note: str = 'Metrics recomputed from saved predictions rounded to 2 decimals'


class ForecastPoint(BaseModel):
    local_hour: str
    actual: int
    predicted: float


class OverviewResponse(BaseModel):
    period: Period
    kpi: OverviewKpi
    hourly_demand: list[HourlyDemand]
    top_zones: list[TopZone]
    zone_demand: list[ZoneDemand]
    borough_demand: list[BoroughDemand]
    forecast: ForecastMetrics
    demand_unit: str = 'pickups'
    hourly_aggregation: str = 'sum by local hour of day over selected calendar dates'


class ZoneReference(BaseModel):
    location_id: int
    name: str
    borough: str
    area_km2: float | None = None
    has_demand_grid: bool


class ZoneDetails(ZoneReference):
    pickups: int | None
    status: DemandStatus
    period: Period
