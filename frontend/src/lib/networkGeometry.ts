import type { GraphEdge } from '../services/graphService'

export function flowLine(edge: GraphEdge): [number, number][] {
  if (edge.src === edge.dst) throw new Error('Self-loop cannot be drawn as an interzone flow')
  const dx = edge.dst_lon - edge.src_lon
  const dy = edge.dst_lat - edge.src_lat
  const distance = Math.hypot(dx, dy)
  const bend = Math.min(0.015, distance * 0.18)
  const perpendicular: [number, number] = distance ? [-dy / distance, dx / distance] : [0, 0]
  return [[edge.src_lon, edge.src_lat],
    [(edge.src_lon + edge.dst_lon) / 2 + perpendicular[0] * bend,
     (edge.src_lat + edge.dst_lat) / 2 + perpendicular[1] * bend],
    [edge.dst_lon, edge.dst_lat]]
}

export function flowFeatures(edges: GraphEdge[]) {
  return { type: 'FeatureCollection', features: edges.filter(edge => !edge.is_self_loop && edge.src !== edge.dst).map(edge => ({
    type: 'Feature', geometry: { type: 'LineString', coordinates: flowLine(edge) },
    properties: { src: edge.src, dst: edge.dst, src_name: edge.src_name, dst_name: edge.dst_name, src_borough: edge.src_borough, dst_borough: edge.dst_borough,
      trip_count: edge.trip_count },
  })) }
}

export function destinationFeatures(edges: GraphEdge[]) {
  return { type: 'FeatureCollection', features: edges.filter(edge => !edge.is_self_loop && edge.src !== edge.dst).map(edge => ({
    type: 'Feature', geometry: { type: 'Point', coordinates: [edge.dst_lon, edge.dst_lat] },
    properties: { src: edge.src, dst: edge.dst, trip_count: edge.trip_count },
  })) }
}
