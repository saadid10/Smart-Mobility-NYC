import { useEffect, useRef, useState } from 'react'
import * as maplibregl from 'maplibre-gl'
import type { GeoJSONSource, Map as MapLibreMap } from 'maplibre-gl'
import workerUrl from 'maplibre-gl/dist/maplibre-gl-worker.mjs?worker&url'
import 'maplibre-gl/dist/maplibre-gl.css'
import { Layers3, RotateCcw } from 'lucide-react'
import { MapLibreOverlay } from '@deck.gl/maplibre'
import { ArcLayer } from '@deck.gl/layers'
import { dashboardService } from '../../services/dashboardService'
import type { GraphEdge } from '../../services/graphService'
import { geographicTlcFeatures, withAbortTimeout } from '../../lib/mapAssets'
import { ZoneSvgFallback } from './ZoneSvgFallback'
import { destinationFeatures, flowFeatures } from '../../lib/networkGeometry'
import { Button } from '../ui/button'
import type { GeographicFeature } from '../../types/dashboard'
import { mapNumber, mapTooltip } from './mapTooltip'

const STYLE = 'https://tiles.openfreemap.org/styles/dark'
const CENTER: [number, number] = [-73.94, 40.735]
const LOCAL_STYLE: maplibregl.StyleSpecification = { version: 8, sources: {},
  layers: [{ id: 'background', type: 'background', paint: { 'background-color': '#0b1724' } }] }
maplibregl.setWorkerUrl(workerUrl)

export function NetworkMap({ flows, selectedZone, onSelect, direction }: {
  flows: GraphEdge[]; selectedZone: number | null; onSelect: (id: number | null) => void; direction: 'in' | 'out'
}) {
  const container = useRef<HTMLDivElement>(null)
  const mapRef = useRef<MapLibreMap | null>(null)
  const overlayRef = useRef<MapLibreOverlay | null>(null)
  const popupRef = useRef<maplibregl.Popup | null>(null)
  const flowsRef = useRef(flows)
  useEffect(() => { flowsRef.current = flows }, [flows])
  const selectRef = useRef(onSelect)
  useEffect(() => { selectRef.current = onSelect }, [onSelect])
  const [mode3d, setMode3d] = useState(true)
  const [opacity, setOpacity] = useState(.8)
  const [corridor, setCorridor] = useState<GraphEdge | null>(null)
  const [ready, setReady] = useState(false)
  const [loading, setLoading] = useState(true)
  const [error, setError] = useState<string | null>(null)
  const [fallback, setFallback] = useState(false)
  const [zoneCount, setZoneCount] = useState(0)
  const [geometries, setGeometries] = useState<GeographicFeature[]>([])
  const maximum = Math.max(0, ...flows.map(flow => flow.trip_count))

  useEffect(() => {
    if (!container.current) return
    let cancelled = false
    let done = false
    let failed = false
    let timeout: ReturnType<typeof setTimeout> | undefined
    let styleTimeout: ReturnType<typeof setTimeout> | undefined
    const fail = (message: string) => { if (cancelled) return; failed = true; clearTimeout(timeout); clearTimeout(styleTimeout); setError(message); setLoading(false) }
    timeout = setTimeout(() => fail('Map initialization timed out. Check WebGL, the map worker and local TLC geometry.'), 20000)
    async function initialize() {
      const [styleResult, geoResult] = await Promise.allSettled([
        withAbortTimeout(signal => fetch(STYLE, { signal }).then(async response => {
          if (!response.ok) throw new Error(`Map style HTTP ${response.status}`)
          return response.json() as Promise<maplibregl.StyleSpecification>
        }), 3500),
        withAbortTimeout(signal => dashboardService.getGeographicFeatures(signal), 10000),
      ])
      if (cancelled || failed || !container.current) return
      if (geoResult.status === 'rejected') { console.error('TLC GeoJSON:', geoResult.reason); fail('Local TLC geometry could not be loaded. Check /taxi_zones_4326.geojson.'); return }
      let geographic
      try { geographic = geographicTlcFeatures(geoResult.value) }
      catch (cause) { console.error('TLC geometries:', cause); fail('The TLC GeoJSON does not contain 263 distinct geometries.'); return }
      setGeometries(geographic)
      if (new URLSearchParams(window.location.search).has('fallback2d')) { fail('2D fallback selected.'); return }
      const box = container.current.getBoundingClientRect()
      if (box.width < 1 || box.height < 1) { fail('The map container has zero width or height.'); return }
      const remoteStyle = styleResult.status === 'fulfilled' && styleResult.value?.version === 8
      if (!remoteStyle) setFallback(true)
      let map: MapLibreMap
      try { map = new maplibregl.Map({ container: container.current, style: remoteStyle ? styleResult.value : LOCAL_STYLE,
        center: CENTER, zoom: 10.1, pitch: 56, bearing: -28, minZoom: 8.5, maxZoom: 15, attributionControl: false }) }
      catch (cause) { console.error('MapLibre:', cause); fail('MapLibre could not start. Check browser WebGL support.'); return }
      mapRef.current = map
      map.addControl(new maplibregl.NavigationControl(), 'top-right')
      overlayRef.current = new MapLibreOverlay({ interleaved: false, layers: [] })
      map.addControl(overlayRef.current)
      map.addControl(new maplibregl.AttributionControl({ compact: false }), 'bottom-right')
      map.on('error', event => {
        if (cancelled || failed) return
        const message = event.error?.message ?? ''
        console.error('Mobility map:', event.error)
        if (/worker failed to load|webgl|context lost/i.test(message)) fail('MapLibre worker or WebGL failed. Check browser graphics settings.')
      })
      map.once('style.load', () => {
        if (cancelled || failed) return
        try {
          map.addSource('tlc-zones', { type: 'geojson', data: { type: 'FeatureCollection', features: geographic } as never, promoteId: 'LocationID' })
          map.addLayer({ id: 'tlc-fill', type: 'fill', source: 'tlc-zones', paint: { 'fill-color': '#155569', 'fill-opacity': 0.28 } })
          map.addLayer({ id: 'tlc-line', type: 'line', source: 'tlc-zones', paint: { 'line-color': '#4b91a2', 'line-opacity': 0.55, 'line-width': 0.65 } })
          map.addSource('graph-flows', { type: 'geojson', data: flowFeatures([]) as never })
          map.addSource('graph-endpoints', { type: 'geojson', data: destinationFeatures([]) as never })
          map.addLayer({ id: 'graph-lines', type: 'line', source: 'graph-flows', paint: { 'line-color': '#5eead4', 'line-opacity': 0.72, 'line-width': 2 } })
          map.addLayer({ id: 'graph-ends', type: 'circle', source: 'graph-endpoints', paint: { 'circle-radius': 3.5, 'circle-color': '#b7fff2', 'circle-stroke-width': 1, 'circle-stroke-color': '#0b1724' } })
          map.on('click', 'tlc-fill', event => { const id = Number(event.features?.[0]?.properties?.LocationID); if (Number.isFinite(id)) selectRef.current(id) })
          const showPopup = (point: { x: number; y: number }, content: HTMLElement) => { popupRef.current ??= new maplibregl.Popup({ closeButton: false, offset: 12, maxWidth: '292px', className: 'smart-map-popup', anchor: 'top' }); const width=map.getCanvas().clientWidth, height=map.getCanvas().clientHeight; const anchor=map.unproject([Math.min(Math.max(point.x, 155), width-155), Math.min(Math.max(point.y, 180), height-240)]); popupRef.current.setLngLat(anchor).setDOMContent(content); if (!popupRef.current.isOpen()) popupRef.current.addTo(map) }
          const flowContent = (flow: Pick<GraphEdge,'src_name'|'dst_name'|'trip_count'|'src_borough'|'dst_borough'>) => mapTooltip({ title: 'OD corridor', subtitle: `${flow.src_name} → ${flow.dst_name}`, metric: 'Trip volume', value: mapNumber(flow.trip_count, 0), unit: 'observed trips · directed OD', period: 'October 2026 · GraphX export', details: [{ label: 'Origin', value: `${flow.src_name} · ${flow.src_borough}` }, { label: 'Destination', value: `${flow.dst_name} · ${flow.dst_borough}` }] })
          map.on('mousemove', 'graph-lines', event => { const row = event.features?.[0]?.properties; if (row) showPopup(event.point, flowContent({ src_name: String(row.src_name), dst_name: String(row.dst_name), trip_count: Number(row.trip_count), src_borough: String(row.src_borough ?? ''), dst_borough: String(row.dst_borough ?? '') })) })
          map.on('mouseleave', 'graph-lines', () => popupRef.current?.remove())
          map.on('click', 'graph-lines', event => { const row = event.features?.[0]?.properties; if (row) { const flow = flowsRef.current.find(item => item.src === Number(row.src) && item.dst === Number(row.dst)); if (flow) setCorridor(flow) } })
          map.on('mousemove', 'tlc-fill', event => { if (map.queryRenderedFeatures(event.point, { layers: ['graph-lines'] }).length) return; const id = Number(event.features?.[0]?.properties?.LocationID); const item = geographic.find(feature => feature.properties.LocationID === id); if (!item) return; const trips = flowsRef.current.filter(flow => flow.src === id || flow.dst === id).reduce((sum, flow) => sum + flow.trip_count, 0); showPopup(event.point, mapTooltip({ title: item.properties.Zone, subtitle: `${item.properties.Borough} · TLC #${id}`, metric: 'Visible OD trips', value: mapNumber(trips, 0), unit: 'trips in displayed corridors', period: 'October 2026 · GraphX export' })) })
          map.on('mouseleave', 'tlc-fill', () => popupRef.current?.remove())
          map.on('mouseenter', 'graph-lines', () => { map.getCanvas().style.cursor = 'pointer' })
          map.on('mouseleave', 'graph-lines', () => { map.getCanvas().style.cursor = '' })
          setZoneCount(geographic.length)
        } catch (cause) { console.error('Mobility layers:', cause); fail('TLC zones or OD lines could not be added to the map.'); return }
        done = true
        clearTimeout(timeout)
        clearTimeout(styleTimeout)
        setReady(true)
        setLoading(false)
      })
      if (remoteStyle) styleTimeout = setTimeout(() => { if (!cancelled && !done && !failed) { setFallback(true); map.setStyle(LOCAL_STYLE) } }, 7000)
    }
    initialize().catch(cause => { console.error('Mobility map:', cause); fail('Map initialization failed. Check the browser console.') })
    return () => { cancelled = true; clearTimeout(timeout); clearTimeout(styleTimeout); popupRef.current?.remove(); mapRef.current?.remove(); mapRef.current = null; overlayRef.current = null }
  }, [])

  useEffect(() => {
    const map = mapRef.current
    if (!ready || !map?.getSource('graph-flows')) return
    ;(map.getSource('graph-flows') as GeoJSONSource).setData(flowFeatures(flows) as never)
    ;(map.getSource('graph-endpoints') as GeoJSONSource).setData(destinationFeatures(flows) as never)
    map.setPaintProperty('graph-lines', 'line-color', direction === 'in' ? '#60a5fa' : '#5eead4')
    map.setPaintProperty('graph-lines', 'line-opacity', mode3d ? 0 : opacity)
    map.setPaintProperty('graph-lines', 'line-width', ['interpolate', ['linear'], ['get', 'trip_count'], 0, 1.3, Math.max(maximum, 1), 6])
    map.setPaintProperty('tlc-fill', 'fill-color', ['case', ['==', ['get', 'LocationID'], selectedZone ?? -1], '#2dd4bf', '#155569'])
    map.setPaintProperty('tlc-fill', 'fill-opacity', ['case', ['==', ['get', 'LocationID'], selectedZone ?? -1], 0.65, 0.28])
    overlayRef.current?.setProps({ layers: mode3d ? [new ArcLayer<GraphEdge>({ id: 'real-od-arcs', data: flows.filter(flow => !flow.is_self_loop && flow.src !== flow.dst), pickable: true, opacity,
      getSourcePosition: flow => [flow.src_lon, flow.src_lat], getTargetPosition: flow => [flow.dst_lon, flow.dst_lat],
      getSourceColor: [34, 211, 238], getTargetColor: [139, 92, 246],
      getWidth: flow => 2 + 9 * Math.sqrt(flow.trip_count / Math.max(maximum, 1)), widthUnits: 'pixels', greatCircle: false,
      getHeight: .55, onClick: info => { if (info.object) { setCorridor(info.object); selectRef.current(direction === 'in' ? info.object.dst : info.object.src) } },
      onHover: info => { map.getCanvas().style.cursor = info.object ? 'pointer' : ''; if (!info.object) { popupRef.current?.remove(); return } const flow=info.object; popupRef.current ??= new maplibregl.Popup({closeButton:false,offset:12,maxWidth:'292px',className:'smart-map-popup',anchor:'top'}); const width=map.getCanvas().clientWidth,height=map.getCanvas().clientHeight; const anchor=map.unproject([Math.min(Math.max(info.x,155),width-155),Math.min(Math.max(info.y,180),height-240)]); popupRef.current.setLngLat(anchor).setDOMContent(mapTooltip({title:'OD corridor',subtitle:`${flow.src_name} → ${flow.dst_name}`,metric:'Trip volume',value:mapNumber(flow.trip_count,0),unit:'observed trips · directed OD',period:'October 2026 · GraphX export',details:[{label:'Origin',value:`${flow.src_name} · ${flow.src_borough}`},{label:'Destination',value:`${flow.dst_name} · ${flow.dst_borough}`}]})); if(!popupRef.current.isOpen())popupRef.current.addTo(map) },
    })] : [] })
  }, [flows, selectedZone, direction, maximum, ready, mode3d, opacity])
  useEffect(() => { mapRef.current?.easeTo({ pitch: mode3d ? 56 : 0, bearing: mode3d ? -28 : 0, duration: 400 }) }, [mode3d])

  return <section className="panel relative min-h-[560px] overflow-hidden lg:min-h-[620px]" aria-label="October 2026 origin destination map" data-map-ready={ready} data-zone-count={zoneCount} data-visible-flows={flows.length} data-map-mode={mode3d ? '3d' : '2d'}>
    <div className="absolute inset-0"><div ref={container} className="h-full w-full bg-[#0b1724]" /></div>
    <div className="smart-map-controls absolute right-14 top-4 z-10 flex flex-col gap-1 p-2"><button aria-label={mode3d?'Switch to 2D':'Switch to 3D'} onClick={() => setMode3d(v => !v)}>{mode3d ? '2D' : '3D'}</button><button aria-label="Fullscreen map" onClick={() => container.current?.parentElement?.requestFullscreen?.()}>Fullscreen</button><label>Opacity <input aria-label="Arc opacity" type="range" min="0.2" max="1" step="0.05" value={opacity} onChange={event => setOpacity(Number(event.target.value))} /></label></div>
    {corridor && <div className="absolute right-4 bottom-5 z-10 max-w-[220px] rounded bg-[#101e30ed] p-3 text-xs"><strong>{corridor.src_name} → {corridor.dst_name}</strong><div>{corridor.trip_count.toLocaleString('en-US')} real trips</div><button className="mt-1 underline" onClick={() => setCorridor(null)}>Clear corridor</button></div>}
    <div className="pointer-events-none absolute inset-0 bg-gradient-to-b from-[#0b12208a] via-transparent to-[#0b1220a8]" />
    <div className="pointer-events-none absolute left-5 top-5 z-10 rounded-lg border border-[#365267] bg-[#101e30ed] px-4 py-3"><div className="flex items-center gap-2 text-[10px] font-bold uppercase tracking-[.18em] text-[#6fe4d4]"><Layers3 size={14} /> OD NETWORK</div><div className="font-display mt-1 text-lg font-bold">TLC mobility flows</div><div className="mt-1 text-[11px] text-[#9eb1c4]">October 2026 · {flows.length} visible corridors</div></div>
    {loading && !error && <div role="status" className="absolute inset-0 z-20 flex items-center justify-center bg-[#0b1220d9] text-sm text-[#b3c8d6]">Loading TLC zones and selected flows…</div>}
    {error && geometries.length > 0 && <div className="absolute inset-0 z-20"><ZoneSvgFallback features={geometries} selected={selectedZone} onSelect={id => onSelect(id)} color={id => id === selectedZone ? '#2dd4bf' : '#155569'} flows={flows} /><div className="absolute left-4 top-4 rounded bg-[#101e30ed] p-2 text-xs">2D OD fallback · {error}</div></div>}
    {error && geometries.length === 0 && <div role="alert" className="absolute inset-0 z-20 flex items-center justify-center bg-[#0b1220ed] px-8 text-center text-sm text-[#f0b4ae]">{error}</div>}
    {!loading && !error && fallback && <div role="status" className="pointer-events-none absolute left-5 right-16 top-32 z-20 max-w-[390px] rounded-lg border border-[#805d44] bg-[#2b2421ed] px-3 py-2 text-[11px] text-[#f1c5a6]">External tiles unavailable. Local TLC boundaries and OD flows remain interactive.</div>}
    <div className="absolute bottom-5 left-5 z-10 max-w-[250px] rounded-lg border border-[#355064] bg-[#101e30ef] p-3 text-[11px] text-[#b8d0d9]"><div className="font-bold text-[#e5f3f3]">Directed OD relationship</div><p className="mt-1 leading-4">Arc width = real trip volume. Cyan origin → violet destination. Height is visual, not an actual route.</p><div className="mt-2 text-[#79dfd0]">Self-loops are counted separately.</div></div>
    <Button variant="outline" size="icon" title="Reset map view" aria-label="Reset map view" className="absolute right-4 top-28 z-10" onClick={() => mapRef.current?.flyTo({ center: CENTER, zoom: 10.1 })}><RotateCcw size={15} /></Button>
  </section>
}
