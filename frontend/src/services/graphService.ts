const API_BASE = (import.meta.env?.VITE_API_BASE_URL || 'http://127.0.0.1:8000').replace(/\/$/, '')

export interface GraphSource { period: '2026-10'; scope: string; source_export: string; source_analysis: string; metrics_note: string }
export interface GraphVertex { id: number; name: string; borough: string; lon: number; lat: number; area_km2: number; in_degree: number; out_degree: number; in_trips: number; out_trips: number; loop_trips: number; pagerank: number; component_id: number; isolated: boolean }
export interface GraphEdge { src: number; dst: number; src_name: string; dst_name: string; src_borough: string; dst_borough: string; src_lon: number; src_lat: number; dst_lon: number; dst_lat: number; trip_count: number; is_self_loop: false }
export interface GraphSummary { source: GraphSource; statistics: { vertices: number; edges: number; non_loop_edges: number; self_loop_edges: number; graph_trips: number; self_loop_trips: number; weak_component_count: number; largest_weak_component_size: number; isolated_vertex_count: number; isolated_vertex_ids: number[] } }
export interface GraphEdges { source: GraphSource; zone_id: number | null; direction: 'in' | 'out' | 'global'; available_connections: number; visible_connections: number; visible_trips: number; loop_trips_excluded_from_lines: number; items: GraphEdge[] }
export interface GraphCorridor { rank: number; src: number; dst: number; src_zone: string; dst_zone: string; src_borough: string; dst_borough: string; trip_count: number; share_graph_trips: number }
export interface GraphComponents { source: GraphSource; count: number; items: { component_id: number; size: number }[]; isolated_vertex_ids: number[]; note: string }

async function get<T>(path: string, signal?: AbortSignal): Promise<T> {
  let response: Response
  try { response = await fetch(`${API_BASE}${path}`, { signal }) }
  catch (error) { if (error instanceof DOMException && error.name === 'AbortError') throw error; throw new Error('FastAPI is unavailable. Start the backend on port 8000.') }
  if (!response.ok) { const detail = await response.json().catch(() => ({})) as { detail?: string }; throw new Error(detail.detail || `Graph API error ${response.status}`) }
  return response.json() as Promise<T>
}

export function graphEdgesQuery(zoneId: number | null, direction: 'in' | 'out', topN: number): string {
  const params = new URLSearchParams({ top_n: String(topN) })
  if (zoneId !== null) { params.set('zone_id', String(zoneId)); params.set('direction', direction) }
  return params.toString()
}

export const graphService = {
  summary: (signal?: AbortSignal) => get<GraphSummary>('/api/graph/summary', signal),
  vertices: (signal?: AbortSignal) => get<{ source: GraphSource; total: number; items: GraphVertex[] }>('/api/graph/vertices', signal),
  pagerank: (signal?: AbortSignal) => get<{ source: GraphSource; items: GraphVertex[] }>('/api/graph/pagerank?top_n=10', signal),
  corridors: (signal?: AbortSignal) => get<{ source: GraphSource; items: GraphCorridor[] }>('/api/graph/corridors?top_n=20', signal),
  components: (signal?: AbortSignal) => get<GraphComponents>('/api/graph/components', signal),
  edges: (zoneId: number | null, direction: 'in' | 'out', topN: number, signal?: AbortSignal) => get<GraphEdges>(`/api/graph/edges?${graphEdgesQuery(zoneId, direction, topN)}`, signal),
}
