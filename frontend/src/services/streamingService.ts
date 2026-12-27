const BASE = (import.meta.env.VITE_API_BASE_URL || 'http://127.0.0.1:8000').replace(/\/$/, '')

export interface StreamingBatch {
  batch_id: number; historical_hour: number; events: number; eligible: number; excluded: number
  cumulative_events: number; cumulative_eligible: number; cumulative_excluded: number
  committed_utc: string; commit_state: 'committed'; trigger_duration_ms: number | null
  observed_throughput_events_s: number | null; phase: string
}
export interface StreamingSummary {
  source: string; dataset_kind: string; simulation_notice: string; run_status: string
  historical_period: { start_local: string; end_exclusive_local: string; time_convention: string }
  kpis: { events: number; eligible_pickups: number; excluded_special_events: number; micro_batches: number }
  animation: { active_spark_query: boolean }; commits: number; detailed_cells: number
}
export interface StreamingRecovery {
  checkpoint: { status: string; controlled_pause_after_files: number; resume_from_batch_id: number; failure_recovery_tested: boolean }
  controlled_stop_after_batch: number; resume_first_batch: number; commits: number; offsets: number; scope: string
}
export interface StreamingConsistency {
  comparison: { status: string; detailed_cells: number; different_cells: number; batch_total: number; stream_total: number }
  audit: { events: number; eligible: number; excluded: number; sum_batch_deltas: number; detailed_cells: number; geographic_zone_hour_cells: number; source_batch_stream_cell_equality: boolean; increment_per_file_equality: boolean }
  scope: string
}
export interface StreamingZone { zone_id: number; pickup_count: number }
export type ZoneScope = 'batch' | 'cumulative'

async function get<T>(path: string, signal?: AbortSignal): Promise<T> {
  let response: Response
  try { response = await fetch(`${BASE}/api/streaming${path}`, { signal }) }
  catch (error) { if (error instanceof DOMException && error.name === 'AbortError') throw error; throw new Error('FastAPI is unavailable. Start the backend on port 8000 and retry.') }
  if (!response.ok) throw new Error(`Streaming export request failed (HTTP ${response.status})`)
  return response.json() as Promise<T>
}

export const streamingService = {
  summary: (signal?: AbortSignal) => get<StreamingSummary>('/summary', signal),
  batches: (signal?: AbortSignal) => get<{ items: StreamingBatch[]; total: number }>('/batches', signal),
  recovery: (signal?: AbortSignal) => get<StreamingRecovery>('/recovery', signal),
  consistency: (signal?: AbortSignal) => get<StreamingConsistency>('/consistency', signal),
  zones: (batchId: number, scope: ZoneScope, signal?: AbortSignal) => get<{ batch_id: number; scope: ZoneScope; items: StreamingZone[] }>(`/zones?batch_id=${batchId}&scope=${scope}`, signal),
  zoneSeries: (zoneId: number, signal?: AbortSignal) => get<{zone_id: number; items: {batch_id:number; historical_hour:number; pickup_count:number; cumulative_pickups:number}[]}>(`/zones/${zoneId}/series`, signal),
}
