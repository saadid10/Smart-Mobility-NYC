export type Borough = 'Manhattan' | 'Queens' | 'Brooklyn' | 'Bronx' | 'Staten Island' | 'EWR'
export type DemandStatus = 'available' | 'zero' | 'missing'
export interface DashboardFilters { startDate:string; endDate:string; borough?:Borough; zoneId?:number; hour?:number }
export interface Period { startDate:string; endDate:string; timezone:string; geographicScope:string }
export interface OverviewKpi { totalPickups:number; geographicZones:number; peakDemandHour:{hour:number;pickups:number}|null; modelR2:number|null; modelR2Scope:string; period:Period }
export interface HourlyDemand { hour:number; pickups:number }
export interface ZoneDemand { locationId:number; name:string; borough:string; pickups:number; status:DemandStatus }
export interface TopZone extends ZoneDemand { rank:number }
export interface BoroughDemand { borough:string; pickups:number; zones:number }
export interface ZoneDetails { locationId:number; name:string; borough:string; areaKm2:number|null; hasDemandGrid:boolean; pickups:number|null; status:DemandStatus; period:Period }
export interface ForecastMetrics { model:string; split:'val'|'test'; mae:number; rmse:number; r2:number|null; count:number; startLocalHour:string; endLocalHour:string; timezone:string; precisionNote:string }
export interface ForecastSeries { localHour:string; actual:number; predicted:number }
export interface GeographicFeature { type:'Feature'; properties:{LocationID:number; Borough:string; Zone:string; area_km2?:number; centroid_lon?:number; centroid_lat?:number; is_special_zone?:boolean}; geometry:{type:string;coordinates:unknown} }
export interface GeographicFeatures { type:'FeatureCollection'; features:GeographicFeature[] }
export interface OverviewData { period:Period; kpi:OverviewKpi; hourlyDemand:HourlyDemand[]; topZones:TopZone[]; zoneDemand:ZoneDemand[]; boroughDemand:BoroughDemand[]; forecast:ForecastMetrics; sourceNote:string }
