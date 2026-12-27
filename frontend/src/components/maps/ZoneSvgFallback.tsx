import type { GeographicFeature } from '../../types/dashboard'

type Point = [number, number]
function rings(feature: GeographicFeature): Point[][] {
  const raw = feature.geometry.coordinates as unknown
  if (!Array.isArray(raw)) return []
  const polygons = feature.geometry.type === 'MultiPolygon' ? raw : [raw]
  return (polygons as Point[][][]).flatMap(polygon => polygon.filter(ring => Array.isArray(ring)))
}
const project = ([lon, lat]: Point) => `${((lon + 74.28) / .65 * 1000).toFixed(1)},${((40.94 - lat) / .48 * 700).toFixed(1)}`

/** Low cost, geographic 2D view for browsers without a usable WebGL context. */
export function ZoneSvgFallback({ features, selected, onSelect, color, flows = [] }: { features: GeographicFeature[]; selected: number | null; onSelect: (id: number) => void; color: (id: number) => string; flows?: { src_lon: number; src_lat: number; dst_lon: number; dst_lat: number; trip_count: number }[] }) {
  return <svg viewBox="0 0 1000 700" preserveAspectRatio="xMidYMid meet" className="h-full w-full bg-[#0b1724]" role="img" aria-label="2D TLC zone fallback map">
    {features.map(feature => <path key={feature.properties.LocationID} d={rings(feature).map(ring => `M${ring.map(project).join(' L')} Z`).join(' ')} fill={color(feature.properties.LocationID)} fillOpacity={selected === feature.properties.LocationID ? .95 : .72} stroke={selected === feature.properties.LocationID ? '#e6fff9' : '#56869a'} strokeWidth={selected === feature.properties.LocationID ? 2.5 : .65} fillRule="evenodd" onClick={() => onSelect(feature.properties.LocationID)} className="cursor-pointer"><title>{feature.properties.Zone} · {feature.properties.Borough}</title></path>)}
    {flows.map((flow, index) => <line key={index} x1={Number(project([flow.src_lon, flow.src_lat]).split(',')[0])} y1={Number(project([flow.src_lon, flow.src_lat]).split(',')[1])} x2={Number(project([flow.dst_lon, flow.dst_lat]).split(',')[0])} y2={Number(project([flow.dst_lon, flow.dst_lat]).split(',')[1])} stroke="#64d9f6" strokeOpacity=".75" strokeWidth={1 + 4 * flow.trip_count / Math.max(1, ...flows.map(item => item.trip_count))}><title>{flow.trip_count.toLocaleString('en-US')} trips</title></line>)}
  </svg>
}
