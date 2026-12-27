import { useEffect, useRef, useState } from 'react'
import * as maplibregl from 'maplibre-gl'
import type { Map as MapLibreMap } from 'maplibre-gl'
import workerUrl from 'maplibre-gl/dist/maplibre-gl-worker.mjs?worker&url'
import 'maplibre-gl/dist/maplibre-gl.css'
import { dashboardService } from '../../services/dashboardService'
import { geographicTlcFeatures, withAbortTimeout } from '../../lib/mapAssets'
import type { GeographicFeature } from '../../types/dashboard'
import type { Segment } from '../../services/forecastService'
import { ZoneSvgFallback } from './ZoneSvgFallback'
import type { MapLibreOverlay } from '@deck.gl/maplibre'
import { mapNumber, mapTooltip } from './mapTooltip'

maplibregl.setWorkerUrl(workerUrl)
const STYLE = 'https://tiles.openfreemap.org/styles/dark'
const FALLBACK: maplibregl.StyleSpecification = { version: 8, sources: {}, layers: [{ id: 'background', type: 'background', paint: { 'background-color': '#0b1724' } }] }
export type Measure = 'observed' | 'predicted' | 'mae' | 'rmse' | 'bias' | 'absolute_bias'
const metricValue = (row: Segment | undefined, measure: Measure) => !row ? null : measure === 'observed' ? row.actual_total ?? null : measure === 'predicted' ? row.predicted_total ?? null : measure === 'absolute_bias' ? row.bias == null ? null : Math.abs(row.bias) : row[measure]
const metricLabels: Record<Measure,string> = {observed:'Observed demand',predicted:'Predicted demand',mae:'MAE',rmse:'RMSE',bias:'Prediction bias',absolute_bias:'Absolute bias'}
function forecastTooltip(feature: GeographicFeature, row: Segment | undefined, measure: Measure, period: string) {
  return mapTooltip({title:feature.properties.Zone,subtitle:`${feature.properties.Borough} · TLC #${feature.properties.LocationID}`,metric:metricLabels[measure],value:mapNumber(metricValue(row,measure),2),unit:measure==='observed'||measure==='predicted'?'total pickups':'pickups / zone-hour',period,details:[
    {label:'Observed',value:mapNumber(row?.actual_total,1)},{label:'Predicted',value:mapNumber(row?.predicted_total,1)},
    {label:'MAE',value:mapNumber(row?.mae,2)},{label:'RMSE',value:mapNumber(row?.rmse,2)},
    {label:'Bias',value:mapNumber(row?.bias,2)},{label:'Observations',value:mapNumber(row?.n,0)},
  ]})
}

export function ForecastMap({ zones, measure, selectedZone, borough, onSelect, scopeLabel }: { zones: Segment[]; measure: Measure; selectedZone: number | null; borough: string; onSelect: (id: number | null) => void; scopeLabel: string }) {
  const container = useRef<HTMLDivElement>(null)
  const mapRef = useRef<MapLibreMap | null>(null)
  const selectRef = useRef(onSelect)
  const rowsRef = useRef(zones)
  const measureRef = useRef(measure)
  const scopeRef = useRef(scopeLabel)
  const popupRef = useRef<maplibregl.Popup | null>(null)
  const markerRef = useRef<maplibregl.Marker | null>(null)
  const resizeObserverRef = useRef<ResizeObserver | null>(null)
  const columnsRef = useRef<MapLibreOverlay | null>(null)
  useEffect(() => { selectRef.current = onSelect }, [onSelect])
  useEffect(() => { rowsRef.current = zones }, [zones])
  useEffect(() => { measureRef.current = measure }, [measure])
  useEffect(() => { scopeRef.current = scopeLabel }, [scopeLabel])
  const [mode3d, setMode3d] = useState(true)
  const [geometryMode, setGeometryMode] = useState<'zones' | 'columns'>('zones')
  const [scale, setScale] = useState(1)
  const [opacity, setOpacity] = useState(.8)
  const [features, setFeatures] = useState<GeographicFeature[]>([])
  const [ready, setReady] = useState(false)
  const [loading, setLoading] = useState(true)
  const [warning, setWarning] = useState('')
  const [error, setError] = useState('')
  useEffect(() => {
    if (!container.current) return
    let closed = false
    let done = false
    let timer: ReturnType<typeof setTimeout> | undefined
    let fallbackTimer: ReturnType<typeof setTimeout> | undefined
    const fail = (message: string) => { if (!closed) { setError(message); setLoading(false); clearTimeout(timer); clearTimeout(fallbackTimer) } }
    timer = setTimeout(() => fail('Map initialization timed out. Check WebGL, worker and local TLC GeoJSON.'), 20000)
    async function start() {
      const [style, geo] = await Promise.allSettled([
        withAbortTimeout(async signal => { const response = await fetch(STYLE, { signal }); if (!response.ok) throw new Error(`HTTP ${response.status}`); return await response.json() as maplibregl.StyleSpecification }, 3500),
        withAbortTimeout(signal => dashboardService.getGeographicFeatures(signal), 10000),
      ])
      if (closed || !container.current) return
      if (geo.status !== 'fulfilled') { fail('Local TLC GeoJSON is unavailable. Check /taxi_zones_4326.geojson.'); return }
      let geographic: GeographicFeature[]
      try { geographic = geographicTlcFeatures(geo.value) }
      catch { fail('Local GeoJSON must contain 263 distinct TLC zones.'); return }
      setFeatures(geographic)
      if (new URLSearchParams(window.location.search).has('fallback2d')) { fail('2D fallback selected.'); return }
      if (container.current.clientWidth < 1 || container.current.clientHeight < 1) { fail('Map container has zero size.'); return }
      const remote = style.status === 'fulfilled'
      if (!remote) setWarning('External tiles unavailable; local TLC boundaries remain interactive.')
      let map: MapLibreMap
      try { map = new maplibregl.Map({ container: container.current, style: remote ? style.value : FALLBACK, center: [-73.94, 40.735], zoom: 10, pitch: 56, bearing: -28, attributionControl: false }) }
      catch { fail('MapLibre could not initialize. Check browser WebGL support.'); return }
      mapRef.current = map
      const observer = new ResizeObserver(() => map.resize())
      observer.observe(container.current)
      resizeObserverRef.current = observer
      map.addControl(new maplibregl.NavigationControl(), 'top-right')
      map.on('error', event => { const message = event.error?.message || ''; if (/worker failed|webgl|context lost/i.test(message)) fail('MapLibre worker or WebGL failed.'); else if (remote) setWarning('External tiles failed; local TLC zone boundaries remain available.') })
      map.once('style.load', () => {
        if (closed) return
        try {
          map.addSource('zones', { type: 'geojson', data: { type: 'FeatureCollection', features: geographic } as never, promoteId: 'LocationID' })
          map.addLayer({ id: 'zone-extrusion', type: 'fill-extrusion', source: 'zones', paint: { 'fill-extrusion-color': '#64748b', 'fill-extrusion-height': 0, 'fill-extrusion-opacity': .8, 'fill-extrusion-vertical-gradient': true } })
          map.addLayer({ id: 'zone-fill', type: 'fill', source: 'zones', paint: { 'fill-color': '#64748b', 'fill-opacity': .45 } })
          map.addLayer({ id: 'zone-outline', type: 'line', source: 'zones', paint: { 'line-color': '#76a7b8', 'line-width': .6 } })
          for (const layer of ['zone-fill', 'zone-extrusion']) map.on('click', layer, event => { const id = Number(event.features?.[0]?.properties?.LocationID); if (Number.isFinite(id)) selectRef.current(id) })
          for (const layer of ['zone-fill','zone-extrusion']) {
            map.on('mousemove', layer, event => {
            const id = Number(event.features?.[0]?.properties?.LocationID)
            const item = geographic.find(feature => feature.properties.LocationID === id)
            if (!item) return
            const row = rowsRef.current.find(point => point.zone_id === id)
            popupRef.current ??= new maplibregl.Popup({ closeButton: false, offset: 12, maxWidth:'292px', className:'smart-map-popup' })
            popupRef.current.setLngLat(event.lngLat).setDOMContent(forecastTooltip(item,row,measureRef.current,scopeRef.current))
            if(!popupRef.current.isOpen()) popupRef.current.addTo(map)
            })
            map.on('mouseleave', layer, () => popupRef.current?.remove())
          }
          map.on('mouseenter', 'zone-fill', () => { map.getCanvas().style.cursor = 'pointer' })
          map.on('mouseleave', 'zone-fill', () => { map.getCanvas().style.cursor = '' })
          setFeatures(geographic); setReady(true); setLoading(false); done = true; clearTimeout(timer); clearTimeout(fallbackTimer)
        } catch { fail('TLC geometry layer could not be loaded.') }
      })
      if (remote) fallbackTimer = setTimeout(() => { if (!closed && !done) { setWarning('External map style timed out; using local TLC boundaries.'); map.setStyle(FALLBACK) } }, 7000)
    }
    start().catch(() => fail('Map loading failed.'))
    return () => { closed = true; clearTimeout(timer); clearTimeout(fallbackTimer); resizeObserverRef.current?.disconnect(); popupRef.current?.remove(); markerRef.current?.remove(); mapRef.current?.remove(); mapRef.current = null; columnsRef.current = null }
  }, [])
  useEffect(() => {
    const map = mapRef.current
    if (!ready || !map?.getLayer('zone-fill')) return
    const values = new Map(zones.map(row => [row.zone_id, row]))
    const max = Math.max(1, ...zones.map(row => Math.abs(metricValue(row, measure) ?? 0)))
    for (const feature of features) {
      const id = feature.properties.LocationID
      const row = values.get(id)
      const value = metricValue(row, measure)
      map.setFeatureState({ source: 'zones', id }, { value: value ?? 0, available: value !== null && value !== undefined,
        outside: Boolean(borough && feature.properties.Borough !== borough) || (selectedZone !== null && id !== selectedZone), selected: id === selectedZone })
    }
    const state: ['feature-state', string] = ['feature-state', 'value']
    const mag: ['abs', typeof state] = ['abs', state]
    const selected = ['==', ['get', 'LocationID'], selectedZone ?? -1]
    const available = ['boolean', ['feature-state', 'available'], false]
    const outside = ['boolean', ['feature-state', 'outside'], false]
    const color = ['case', selected, '#a8fff0', ['!', available], '#536273', outside, '#203447',
      measure === 'bias' ? ['case', ['<', state, 0], ['interpolate', ['linear'], mag, 0, '#708c99', max, '#3b82f6'], ['interpolate', ['linear'], state, 0, '#708c99', max, '#f9734e']] : ['interpolate', ['linear'], state, 0, '#14566d', max * .3, '#0ea5a4', max * .7, '#34d399', max, '#fbbf24']]
    map.setPaintProperty('zone-fill', 'fill-color', color as never)
    map.setPaintProperty('zone-fill', 'fill-opacity', mode3d ? 0 : opacity)
    map.setPaintProperty('zone-extrusion', 'fill-extrusion-color', color as never)
    map.setPaintProperty('zone-extrusion', 'fill-extrusion-height', mode3d ? ['case', available, ['interpolate', ['linear'], measure === 'bias' ? mag : state, 0, 0, max, 6000 * scale], 0] as never : 0)
    map.setPaintProperty('zone-extrusion', 'fill-extrusion-opacity', mode3d && geometryMode === 'zones' ? opacity : 0)
    map.setPaintProperty('zone-outline', 'line-width', ['case', selected, 2.4, .6] as never)
  }, [zones, measure, selectedZone, borough, ready, features, mode3d, geometryMode, scale, opacity])
  useEffect(() => {
    const map = mapRef.current
    if (!ready || !map || !mode3d || geometryMode !== 'columns') { if (map && columnsRef.current) { map.removeControl(columnsRef.current); columnsRef.current = null } return }
    let cancelled = false
    Promise.all([import('@deck.gl/maplibre'), import('@deck.gl/layers')]).then(([{ MapLibreOverlay }, { ColumnLayer }]) => {
      if (cancelled || !mapRef.current) return
      if (!columnsRef.current) { columnsRef.current = new MapLibreOverlay({ interleaved: false, layers: [] }); map.addControl(columnsRef.current) }
      const values = new Map(zones.map(row => [row.zone_id, row]))
      const data = features.filter(feature => typeof feature.properties.centroid_lon === 'number' && typeof feature.properties.centroid_lat === 'number' && values.has(feature.properties.LocationID) && (!borough || feature.properties.Borough === borough))
      const max = Math.max(1, ...data.map(feature => Math.abs(metricValue(values.get(feature.properties.LocationID), measure) ?? 0)))
      columnsRef.current.setProps({ layers: [new ColumnLayer<GeographicFeature>({ id: 'tlc-centroid-columns', data, pickable: true, extruded: true, diskResolution: 6, radius: 420, opacity,
        getPosition: feature => [feature.properties.centroid_lon!, feature.properties.centroid_lat!],
        getElevation: feature => Math.abs(metricValue(values.get(feature.properties.LocationID), measure) ?? 0), elevationScale: 6000 * scale / max,
        getFillColor: feature => { const v = metricValue(values.get(feature.properties.LocationID), measure) ?? 0; if (feature.properties.LocationID === selectedZone) return [168, 255, 240, 235]; if (measure === 'bias') return v < 0 ? [59, 130, 246, 210] : [249, 115, 78, 210]; const t = Math.max(0, v) / max; return t > .7 ? [251, 191, 36, 220] : t > .3 ? [52, 211, 153, 220] : [14, 165, 164, 210] },
        onClick: info => { if (info.object) selectRef.current(info.object.properties.LocationID) },
        onHover: info => { if (!info.object || !info.coordinate) { popupRef.current?.remove(); return } const row=values.get(info.object.properties.LocationID); popupRef.current??=new maplibregl.Popup({closeButton:false,offset:12,maxWidth:'292px',className:'smart-map-popup'});popupRef.current.setLngLat([info.coordinate[0],info.coordinate[1]]).setDOMContent(forecastTooltip(info.object,row,measure,scopeLabel));if(!popupRef.current.isOpen())popupRef.current.addTo(map) },
      })] })
    }).catch(() => setGeometryMode('zones'))
    return () => { cancelled = true }
  }, [ready, geometryMode, mode3d, zones, measure, features, borough, selectedZone, opacity, scale, scopeLabel])
  useEffect(() => { mapRef.current?.easeTo({ pitch: mode3d ? 56 : 0, bearing: mode3d ? -28 : 0, duration: 400 }) }, [mode3d])
  useEffect(() => { markerRef.current?.remove(); markerRef.current = null; if (selectedZone === null || !ready || !mapRef.current) return; const item = features.find(feature => feature.properties.LocationID === selectedZone); const lon = item?.properties.centroid_lon, lat = item?.properties.centroid_lat; if (typeof lon === 'number' && typeof lat === 'number') { const element = document.createElement('div'); element.style.cssText = 'width:20px;height:20px;border:3px solid #a8fff0;border-radius:50%;background:#0f766e;box-shadow:0 0 0 8px #2dd4bf55,0 0 20px #2dd4bf'; markerRef.current = new maplibregl.Marker({element}).setLngLat([lon,lat]).addTo(mapRef.current); mapRef.current.flyTo({ center: [lon, lat], zoom: 11.3, essential: true }) } }, [selectedZone, features, ready])
  return <section className="panel relative h-[560px] overflow-hidden lg:h-[min(68vh,700px)] lg:min-h-[550px]" aria-label="TLC forecast map" data-map-ready={ready} data-zone-count={features.length} data-map-mode={error && features.length ? 'fallback-2d' : mode3d ? '3d' : '2d'}>
    <div className="absolute inset-0"><div ref={container} className="h-full w-full bg-[#0b1724]" /></div><div className="pointer-events-none absolute left-4 top-4 z-10 rounded border border-[#365267] bg-[#101e30ed] p-3 text-xs"><strong>Historical TLC surface · {measure.replace("_", " ")}</strong><div className="text-[#9db2c2]">263 real zone polygons</div></div>
    <div className="smart-map-controls absolute right-14 top-3 z-10 flex flex-col gap-1 p-2"><button aria-label={mode3d?'Switch to 2D':'Switch to 3D'} onClick={() => setMode3d(v => !v)}>{mode3d ? '2D' : '3D'}</button><button onClick={() => mapRef.current?.flyTo({ center: [-73.94, 40.735], zoom: 10, pitch: mode3d ? 56 : 0, bearing: mode3d ? -28 : 0 })}>Reset</button><button aria-label="Fullscreen map" onClick={() => container.current?.parentElement?.requestFullscreen?.()}>Fullscreen</button></div>
    <select aria-label="Map geometry" className="smart-map-controls absolute right-14 top-32 z-10 p-1 text-[11px]" value={geometryMode} onChange={event => setGeometryMode(event.target.value as 'zones' | 'columns')}><option value="zones">TLC polygons</option><option value="columns">TLC centroids</option></select>
    <div className="absolute bottom-3 left-3 right-3 z-10 flex flex-wrap justify-between gap-2 text-[10px]"><div className="rounded border border-[#365267] bg-[#101e30ed] p-3"><strong>{measure.replace('_', ' ')} · {measure === 'observed' || measure === 'predicted' ? 'total pickups' : 'pickups / zone-hour'}</strong><div className={`mt-2 h-2 w-40 ${measure === 'bias' ? 'bg-gradient-to-r from-blue-500 via-slate-500 to-orange-500' : 'bg-gradient-to-r from-cyan-900 via-emerald-400 to-amber-400'}`} /><div className="flex justify-between"><span>{measure === 'bias' ? 'negative' : '0'}</span><span>{Math.max(0, ...zones.map(z => Math.abs(metricValue(z, measure) ?? 0))).toLocaleString('en-US', { maximumFractionDigits: 1 })}</span></div><div>Height: {measure === 'bias' ? '|bias|' : measure.replace('_', ' ')} · visual scale, not building height</div>{measure === 'bias' && <div>Blue underprediction · orange overprediction</div>}</div><div className="smart-map-controls p-2"><label>Height <input aria-label="Vertical scale" type="range" min="0.25" max="2" step="0.05" value={scale} onChange={e => setScale(Number(e.target.value))} /></label><label>Opacity <input aria-label="Map opacity" type="range" min="0.2" max="1" step="0.05" value={opacity} onChange={e => setOpacity(Number(e.target.value))} /></label></div></div>
    {loading && !error && <div role="status" className="absolute inset-0 flex items-center justify-center bg-[#0b1220cc] text-sm">Loading TLC map…</div>}
    {error && features.length > 0 && <div className="absolute inset-0"><ZoneSvgFallback features={features} selected={selectedZone} onSelect={id => onSelect(id)} color={id => { const v = metricValue(zones.find(row => row.zone_id === id), measure); const max = Math.max(1, ...zones.map(row => Math.abs(metricValue(row, measure) ?? 0))); return v == null ? '#536273' : measure === 'bias' ? v < 0 ? '#3b82f6' : '#f9734e' : `hsl(${190 - 140 * Math.max(0, v) / max} 75% 45%)` }} /><div className="absolute left-4 top-20 rounded bg-[#101e30ed] p-2 text-xs">2D TLC fallback · {error}</div></div>}
    {error && features.length === 0 && <div role="alert" className="absolute inset-0 flex items-center justify-center bg-[#0b1220ee] p-8 text-center text-sm text-red-200">{error}</div>}
    {warning && !loading && !error && <div role="status" className="pointer-events-none absolute left-4 top-20 max-w-xs rounded border border-amber-700 bg-[#25231fee] p-2 text-xs text-amber-100">{warning}</div>}
  </section>
}
