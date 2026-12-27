import type { Borough, ZoneDemand } from '../types/dashboard'

const API_BASE = (import.meta.env?.VITE_API_BASE_URL || 'http://127.0.0.1:8000').replace(/\/$/, '')
export type MonthSelection = 'all' | '2026-01' | '2026-04' | '2026-07' | '2026-10'
export interface SeasonalFilters { month: MonthSelection; borough?: Borough; zoneId?: number; startDate?: string; endDate?: string; hour?: number }
export interface SeasonalAnalytics {
  scope: { months: string[]; start_date: string | null; end_date: string | null; borough: string | null; zone_id: number | null; hour: number | null; timezone: string; coverage: string }
  source: { dataset: string; manifest: string; unit: string }
  kpi: { total_pickups: number; zone_hours: number; geographic_zones: number; zero_demand_zone_hours: number; observed_days: number; daily_average: number | null }
  daily: { date: string; pickups: number }[]
  hourly: { hour: number; pickups: number }[]
  months: { month: string; pickups: number; days: number; daily_average: number | null }[]
  heatmap: { weekday: number; hour: number; pickups: number | null }[]
  zone_demand: { location_id: number; name: string; borough: string; pickups: number; status: 'available' | 'zero' }[]
  top_zones: { location_id: number; name: string; borough: string; pickups: number; status: 'available' | 'zero' }[]
  borough_demand: { borough: string; pickups: number; zones: number }[]
  day_type: { type: string; pickups: number; days: number; daily_average: number | null }[]
  elapsed_ms: number
}

export function seasonalQuery(filters: SeasonalFilters): string {
  const params = new URLSearchParams({ month: filters.month })
  if (filters.borough) params.set('borough', filters.borough)
  if (filters.zoneId !== undefined) params.set('zone_id', String(filters.zoneId))
  if (filters.startDate) params.set('start_date', filters.startDate)
  if (filters.endDate) params.set('end_date', filters.endDate)
  if (filters.hour !== undefined) params.set('hour', String(filters.hour))
  return params.toString()
}

export async function getSeasonalAnalytics(filters: SeasonalFilters, signal?: AbortSignal): Promise<SeasonalAnalytics> {
  let response: Response
  try { response = await fetch(`${API_BASE}/api/demand/analytics?${seasonalQuery(filters)}`, { signal }) }
  catch (error) { if (error instanceof DOMException && error.name === 'AbortError') throw error; throw new Error('FastAPI is unavailable. Start the backend on port 8000.') }
  if (!response.ok) {
    const detail = await response.json().catch(() => ({})) as { detail?: string }
    throw new Error(detail.detail || `API error ${response.status}`)
  }
  return response.json() as Promise<SeasonalAnalytics>
}

export function asMapDemand(data: SeasonalAnalytics): ZoneDemand[] {
  return data.zone_demand.map(item => ({ locationId: item.location_id, name: item.name, borough: item.borough, pickups: item.pickups, status: item.status }))
}
