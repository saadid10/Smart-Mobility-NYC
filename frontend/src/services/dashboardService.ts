import type { BoroughDemand, DashboardFilters, ForecastMetrics, ForecastSeries, GeographicFeatures, HourlyDemand, OverviewData, OverviewKpi, Period, TopZone, ZoneDemand, ZoneDetails } from '../types/dashboard'

const API_BASE=(import.meta.env.VITE_API_BASE_URL || 'http://127.0.0.1:8000').replace(/\/$/,'')

interface ApiPeriod { start_date:string; end_date:string; timezone:string; geographic_scope:string }
interface ApiOverview {
  period:ApiPeriod
  kpi:{total_pickups:number;geographic_zones:number;peak_demand_hour:{hour:number;pickups:number}|null;model_r2:number|null;model_r2_scope:string;period:ApiPeriod}
  hourly_demand:HourlyDemand[]
  top_zones:ApiZone[]
  zone_demand:ApiZone[]
  borough_demand:BoroughDemand[]
  forecast:ApiForecast
}
interface ApiZone { location_id:number; name:string; borough:string; pickups:number; status:'available'|'zero'|'missing';rank?:number }
interface ApiForecast {model:string;split:'val'|'test';mae:number;rmse:number;r2:number|null;count:number;start_local_hour:string;end_local_hour:string;timezone:string;precision_note:string}

function period(value:ApiPeriod):Period{return {startDate:value.start_date,endDate:value.end_date,timezone:value.timezone,geographicScope:value.geographic_scope}}
function zone(value:ApiZone):ZoneDemand{return {locationId:value.location_id,name:value.name,borough:value.borough,pickups:value.pickups,status:value.status}}
function forecast(value:ApiForecast):ForecastMetrics{return {model:value.model,split:value.split,mae:value.mae,rmse:value.rmse,r2:value.r2,count:value.count,startLocalHour:value.start_local_hour,endLocalHour:value.end_local_hour,timezone:value.timezone,precisionNote:value.precision_note}}
function query(filters:DashboardFilters){const params=new URLSearchParams({start_date:filters.startDate,end_date:filters.endDate});if(filters.borough)params.set('borough',filters.borough);if(filters.zoneId!==undefined)params.set('zone_id',String(filters.zoneId));if(filters.hour!==undefined)params.set('hour',String(filters.hour));return params}
async function apiGet<T>(path:string,signal?:AbortSignal):Promise<T>{
  let response:Response
  try{response=await fetch(`${API_BASE}${path}`,{signal})}catch(error){if(error instanceof DOMException&&error.name==='AbortError')throw error;throw new Error('FastAPI is unavailable. Start the backend on port 8000 and retry.')}
  if(!response.ok){let message=`API error ${response.status}`;try{const body=await response.json() as {detail?:string};if(body.detail)message=body.detail}catch{ /* keep status */ }throw new Error(message)}
  return response.json() as Promise<T>
}

export interface DashboardService {
  getOverview(filters:DashboardFilters,signal?:AbortSignal):Promise<OverviewData>
  getGeographicFeatures(signal?:AbortSignal):Promise<GeographicFeatures>
  getZoneDetails(locationId:number,filters:Pick<DashboardFilters,'startDate'|'endDate'>,signal?:AbortSignal):Promise<ZoneDetails>
  getForecastSeries(split:'val'|'test',filters:DashboardFilters,signal?:AbortSignal):Promise<ForecastSeries[]>
}

export const dashboardService:DashboardService={
  async getOverview(filters,signal){
    const raw=await apiGet<ApiOverview>(`/api/overview?${query(filters)}`,signal)
    const kpi:OverviewKpi={totalPickups:raw.kpi.total_pickups,geographicZones:raw.kpi.geographic_zones,peakDemandHour:raw.kpi.peak_demand_hour,modelR2:raw.kpi.model_r2,modelR2Scope:raw.kpi.model_r2_scope,period:period(raw.kpi.period)}
    const topZones:TopZone[]=raw.top_zones.map(item=>({...zone(item),rank:item.rank??0}))
    return {period:period(raw.period),kpi,hourlyDemand:raw.hourly_demand,topZones,zoneDemand:raw.zone_demand.map(zone),boroughDemand:raw.borough_demand,forecast:forecast(raw.forecast),sourceNote:'Source: FastAPI · hourly_demand.parquet and ml_predictions.parquet'}
  },
  async getGeographicFeatures(signal){
    const response=await fetch('/taxi_zones_4326.geojson',{signal})
    if(!response.ok)throw new Error(`Local TLC GeoJSON unavailable (HTTP ${response.status})`)
    const data:unknown=await response.json()
    if(!data||typeof data!=='object'||!('type' in data)||data.type!=='FeatureCollection'||!('features' in data)||!Array.isArray(data.features))throw new Error('Invalid TLC GeoJSON FeatureCollection')
    return data as GeographicFeatures
  },
  async getZoneDetails(locationId,filters,signal){
    const params=new URLSearchParams({start_date:filters.startDate,end_date:filters.endDate})
    const raw=await apiGet<{location_id:number;name:string;borough:string;area_km2:number|null;has_demand_grid:boolean;pickups:number|null;status:'available'|'zero'|'missing';period:ApiPeriod}>(`/api/zones/${locationId}?${params}`,signal)
    return {locationId:raw.location_id,name:raw.name,borough:raw.borough,areaKm2:raw.area_km2,hasDemandGrid:raw.has_demand_grid,pickups:raw.pickups,status:raw.status,period:period(raw.period)}
  },
  async getForecastSeries(split,filters,signal){
    const params=query(filters);params.set('split',split)
    const raw=await apiGet<{items:{local_hour:string;actual:number;predicted:number}[]}>(`/api/forecasts/series?${params}`,signal)
    return raw.items.map(item=>({localHour:item.local_hour,actual:item.actual,predicted:item.predicted}))
  },
}
