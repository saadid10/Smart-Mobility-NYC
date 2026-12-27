const BASE = (import.meta.env?.VITE_API_BASE_URL || 'http://127.0.0.1:8000').replace(/\/$/, '')

export type Split = 'train' | 'validation' | 'test'
export type Policy = 'raw' | 'clipped'
export interface Metric { n: number; mae: number | null; rmse: number | null; r2: number | null; bias: number | null; negative_count: number; negative_fraction: number | null; under_count: number; actual_total?: number; predicted_total?: number }
export interface ModelMetric { name: string; split: Split; n: number; mae: number; rmse: number; r2: number; bias: number; clipped_mae?: number; clipped_rmse?: number; clipped_r2?: number; clipped_bias?: number; negative_count?: number; selected_on_validation: boolean; baseline?: boolean }
export interface Segment extends Metric { zone_id?: number; borough?: string; hour?: number; band?: string; time?: string }
export interface Analysis { source: { artifact: string; protocol: string; timezone: string; scope: string }; model: string; split: Split; policy: Policy; filters: { zone_id: number | null; borough: string | null; start_date: string | null; end_date: string | null }; metrics: Metric; series: Segment[]; zones: Segment[]; boroughs: Segment[]; hours: Segment[]; demand_bands: Segment[]; residual_histogram: { lower: number; upper: number; n: number }[] }
export interface Protocol { source: string; selected_model: string; selection_rule: string; periods: Record<string, string>; expected_rows: Record<string, number>; model_inputs: string[]; rolling_protocol: string; prediction_fields: Record<string, string>; available_models: string[]; test_used_for_selection: boolean; limits: string[] }
export interface Filters { model: string; split: Split; policy: Policy; zoneId: number | null; borough: string; startDate: string; endDate: string; granularity: 'hour' | 'day' }

async function get<T>(path: string, signal?: AbortSignal): Promise<T> {
  let response: Response
  try { response = await fetch(`${BASE}${path}`, { signal }) }
  catch (error) { if (error instanceof DOMException && error.name === 'AbortError') throw error; throw new Error('FastAPI is unavailable on port 8000.') }
  if (!response.ok) { const body = await response.json().catch(() => ({})) as { detail?: string }; throw new Error(body.detail || `Forecast API error ${response.status}`) }
  return response.json() as Promise<T>
}

export function analysisQuery(filters: Filters): string {
  const query = new URLSearchParams({ model: filters.model, split: filters.split, policy: filters.policy, granularity: filters.granularity })
  if (filters.zoneId !== null) query.set('zone_id', String(filters.zoneId))
  if (filters.borough) query.set('borough', filters.borough)
  if (filters.startDate) query.set('start_date', filters.startDate)
  if (filters.endDate) query.set('end_date', filters.endDate)
  return query.toString()
}

export const forecastService = {
  protocol: (signal?: AbortSignal) => get<Protocol>('/api/ai-forecast/protocol', signal),
  models: (signal?: AbortSignal) => get<{ source: Record<string, string>; selected_model: string; rows: ModelMetric[] }>('/api/ai-forecast/models', signal),
  analysis: (filters: Filters, signal?: AbortSignal) => get<Analysis>(`/api/ai-forecast/analysis?${analysisQuery(filters)}`, signal),
  hourZones: (filters: Filters, time: string, signal?: AbortSignal) => {
    const query = new URLSearchParams({ time, model: filters.model, split: filters.split, policy: filters.policy })
    if (filters.borough) query.set('borough', filters.borough)
    return get<{ time: string; zones: Segment[] }>(`/api/ai-forecast/hour-zones?${query}`, signal)
  },
}
