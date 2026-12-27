import { useEffect, useRef, useState } from 'react'
import * as maplibregl from 'maplibre-gl'
import type { Map as MapLibreMap } from 'maplibre-gl'
import workerUrl from 'maplibre-gl/dist/maplibre-gl-worker.mjs?worker&url'
import 'maplibre-gl/dist/maplibre-gl.css'
import { Crosshair, Layers3, MapPin, RotateCcw } from 'lucide-react'
import { Button } from '../ui/button'
import { dashboardService } from '../../services/dashboardService'
import { geographicTlcFeatures, withAbortTimeout, zoneMapState } from '../../lib/mapAssets'
import { ZoneSvgFallback } from './ZoneSvgFallback'
import { mapNumber, mapTooltip } from './mapTooltip'
import type { Borough, GeographicFeature, ZoneDemand } from '../../types/dashboard'

const STYLE='https://tiles.openfreemap.org/styles/dark'
const CENTER:[number,number]=[-73.94,40.735]
const FALLBACK_STYLE: maplibregl.StyleSpecification = {
  version: 8,
  sources: {},
  layers: [{ id: 'background', type: 'background', paint: { 'background-color': '#0b1724' } }],
}
maplibregl.setWorkerUrl(workerUrl)
export function DemandMap({selectedZone,onSelect,zoneDemand,boroughFilter,periodLabel,title='NYC taxi zones',metricLabel='Observed demand'}:{selectedZone:number|null;onSelect:(id:number|null)=>void;zoneDemand:ZoneDemand[];boroughFilter?:Borough;periodLabel:string;title?:string;metricLabel?:string}){
  const container=useRef<HTMLDivElement>(null)
  const mapRef=useRef<MapLibreMap|null>(null)
  const selectRef=useRef(onSelect)
  useEffect(()=>{selectRef.current=onSelect},[onSelect])
  const demandRef=useRef(zoneDemand)
  useEffect(()=>{demandRef.current=zoneDemand},[zoneDemand])
  const periodRef=useRef(periodLabel)
  useEffect(()=>{periodRef.current=periodLabel},[periodLabel])
  const metricRef=useRef(metricLabel)
  useEffect(()=>{metricRef.current=metricLabel},[metricLabel])
  const popupRef=useRef<maplibregl.Popup|null>(null)
  const [mode3d,setMode3d]=useState(true)
  const [scale,setScale]=useState(1)
  const [opacity,setOpacity]=useState(.78)
  const [features,setFeatures]=useState<GeographicFeature[]>([])
  const [loading,setLoading]=useState(true)
  const [mapReady,setMapReady]=useState(false)
  const [styleError,setStyleError]=useState(false)
  const [tileError,setTileError]=useState(false)
  const [geoError,setGeoError]=useState(false)
  const [engineError,setEngineError]=useState<string|null>(null)
  const geometry=features.find(item=>item.properties.LocationID===selectedZone)
  const selectedDemand=zoneDemand.find(item=>item.locationId===selectedZone)
  const maximum=Math.max(0,...zoneDemand.map(item=>item.pickups))
  useEffect(()=>{
    if(!container.current)return
    let cancelled=false
    let startTimer:ReturnType<typeof setTimeout>|undefined
    let fallbackTimer:ReturnType<typeof setTimeout>|undefined
    let ready=false
    let failed=false
    const fail=(message:string)=>{if(cancelled)return;failed=true;clearTimeout(startTimer);clearTimeout(fallbackTimer);setEngineError(message);setLoading(false)}
    startTimer=setTimeout(()=>fail('Map initialization timed out. Check WebGL and the local TLC GeoJSON request.'),20000)
    async function initialize(){
      const [styleResult,geoResult]=await Promise.allSettled([
        withAbortTimeout(signal=>fetch(STYLE,{signal}).then(async response=>{if(!response.ok)throw new Error(`Style HTTP ${response.status}`);const style:unknown=await response.json();if(!style||typeof style!=='object'||!('version' in style)||style.version!==8||!('sources' in style)||!('layers' in style))throw new Error('Invalid map style');return style as maplibregl.StyleSpecification}),3500),
        withAbortTimeout(signal=>dashboardService.getGeographicFeatures(signal),10000),
      ])
      if(cancelled||!container.current)return
      const remoteStyle=styleResult.status==='fulfilled'
      if(!remoteStyle){console.warn('OpenFreeMap style unavailable:',styleResult.reason);setStyleError(true)}
      if(geoResult.status==='rejected'){
        console.error('Local TLC GeoJSON:',geoResult.reason)
        setGeoError(true)
        fail('Local TLC GeoJSON could not be loaded. Check /taxi_zones_4326.geojson.')
        return
      }
      let geographic:GeographicFeature[]
      try {geographic=geographicTlcFeatures(geoResult.value)}
      catch(error){console.error('TLC geometries:',error);setGeoError(true);fail('Local TLC GeoJSON does not contain 263 distinct zone geometries.');return}
      setFeatures(geographic)
      if(new URLSearchParams(window.location.search).has('fallback2d')){fail('2D fallback selected.');return}
      const box=container.current.getBoundingClientRect()
      if(box.width<1||box.height<1){fail('Map container has zero width or height. Check the layout.');return}
      let map:MapLibreMap
      try {map=new maplibregl.Map({container:container.current,style:remoteStyle?styleResult.value:FALLBACK_STYLE,center:CENTER,zoom:10.15,pitch:56,bearing:-28,minZoom:8.5,maxZoom:15,attributionControl:false})}
      catch(error){console.error('MapLibre initialization:',error);fail('MapLibre could not initialize. Check WebGL support and the browser console.');return}
      mapRef.current=map
      map.addControl(new maplibregl.NavigationControl(),'top-right')
      map.addControl(new maplibregl.AttributionControl({compact:false}),'bottom-right')
      map.on('error',event=>{
        if(cancelled||failed)return
        const message=event.error?.message??''
        console.error('MapLibre:',event.error)
        if(/worker failed to load|webgl|context lost/i.test(message))fail('MapLibre cannot use its worker or WebGL in this browser. Check the console and browser graphics settings.')
        else if(/tlc-zones|geojson/i.test(message))setGeoError(true)
        else if(remoteStyle)setTileError(true)
      })
      map.once('style.load',()=>{
        if(cancelled||failed)return
        try {
          map.addSource('tlc-zones',{type:'geojson',data:{type:'FeatureCollection',features:geographic} as never,promoteId:'LocationID'})
          map.addLayer({id:'tlc-extrusion',type:'fill-extrusion',source:'tlc-zones',paint:{'fill-extrusion-color':'#2dd4bf','fill-extrusion-height':0,'fill-extrusion-opacity':.78,'fill-extrusion-vertical-gradient':true}})
          map.addLayer({id:'tlc-fill',type:'fill',source:'tlc-zones',paint:{'fill-color':'#38bdf8','fill-opacity':0.055}})
          map.addLayer({id:'tlc-line',type:'line',source:'tlc-zones',paint:{'line-color':'#5ab7ce','line-width':0.75,'line-opacity':0.44}})
          for(const layer of ['tlc-fill','tlc-extrusion'])map.on('click',layer,event=>{const id=Number(event.features?.[0]?.properties?.LocationID);if(Number.isFinite(id))selectRef.current(id)})
          for(const layer of ['tlc-fill','tlc-extrusion']){
            map.on('mousemove',layer,event=>{const id=Number(event.features?.[0]?.properties?.LocationID);const item=geographic.find(feature=>feature.properties.LocationID===id);const demand=demandRef.current.find(row=>row.locationId===id);if(!item)return;popupRef.current??=new maplibregl.Popup({closeButton:false,offset:12,maxWidth:'292px',className:'smart-map-popup'});popupRef.current.setLngLat(event.lngLat).setDOMContent(mapTooltip({title:item.properties.Zone,subtitle:`${item.properties.Borough} · TLC #${id}`,metric:metricRef.current,value:demand?.status==='missing'||!demand?'—':mapNumber(demand.pickups,0),unit:demand?.status==='missing'||!demand?'No saved demand record':'pickups · selected period',period:periodRef.current}));if(!popupRef.current.isOpen())popupRef.current.addTo(map)})
            map.on('mouseleave',layer,()=>popupRef.current?.remove())
          }
          map.on('mouseenter','tlc-fill',()=>{map.getCanvas().style.cursor='pointer'})
          map.on('mouseleave','tlc-fill',()=>{map.getCanvas().style.cursor=''})
          setFeatures(geographic)
        } catch(error){console.error('TLC GeoJSON:',error);setGeoError(true);fail('TLC geometry layer could not be added to MapLibre.');return}
        ready=true
        clearTimeout(startTimer)
        clearTimeout(fallbackTimer)
        setEngineError(null)
        setMapReady(true)
        setLoading(false)
      })
      if(remoteStyle)fallbackTimer=setTimeout(()=>{
        if(cancelled||ready||failed)return
        setStyleError(true)
        map.setStyle(FALLBACK_STYLE)
      },7000)
    }
    initialize().catch(error=>{if(!cancelled){console.error('Map initialization:',error);fail('MapLibre could not initialize the interactive map. Check the browser console.')}})
    return()=>{cancelled=true;clearTimeout(startTimer);clearTimeout(fallbackTimer);popupRef.current?.remove();mapRef.current?.remove();mapRef.current=null}
  },[])
  useEffect(()=>{
    const map=mapRef.current
    if(!mapReady||!map?.getLayer('tlc-fill'))return
    const counts=new Map(zoneDemand.map(item=>[item.locationId,item]))
    for(const feature of features){
      const id=feature.properties.LocationID
      const demand=counts.get(id)
      map.setFeatureState({source:'tlc-zones',id},zoneMapState(feature,demand,selectedZone,boroughFilter))
    }
    const status:['feature-state',string]=['feature-state','status']
    const count:['coalesce',['feature-state',string],number]=['coalesce',['feature-state','pickups'],0]
    const color=['case',['==',['get','LocationID'],selectedZone??-1],'#a8fff0',['==',status,'outside'],'#1b2b3a',['==',status,'missing'],'#536273',['==',status,'zero'],'#235064',['interpolate',['linear'],count,0,'#0d6474',Math.max(maximum,1)*.3,'#0ea5a4',Math.max(maximum,1)*.7,'#34d399',Math.max(maximum,1),'#facc15']]
    map.setPaintProperty('tlc-fill','fill-color',color as never)
    map.setPaintProperty('tlc-fill','fill-opacity',mode3d?0:opacity)
    map.setPaintProperty('tlc-extrusion','fill-extrusion-color',color as never)
    map.setPaintProperty('tlc-extrusion','fill-extrusion-height',mode3d?['case',['==',status,'outside'],0,['==',status,'missing'],0,['interpolate',['linear'],count,0,0,Math.max(maximum,1),6000*scale]] as never:0)
    map.setPaintProperty('tlc-extrusion','fill-extrusion-opacity',mode3d?opacity:0)
    map.setPaintProperty('tlc-line','line-width',['case',['==',['get','LocationID'],selectedZone??-1],2.3,0.75])
    map.setPaintProperty('tlc-line','line-color',['case',['==',['get','LocationID'],selectedZone??-1],'#6ee7d2','#5ab7ce'])
  },[selectedZone,zoneDemand,boroughFilter,features,mapReady,maximum,mode3d,scale,opacity])
  useEffect(()=>{mapRef.current?.easeTo({pitch:mode3d?56:0,bearing:mode3d?-28:0,duration:400})},[mode3d])
  return <section className="panel relative min-h-[560px] overflow-hidden lg:min-h-[620px]" aria-label="New York TLC taxi zone map" data-map-ready={mapReady} data-zone-count={features.length} data-max-pickups={maximum} data-map-mode={mode3d?'3d':'2d'}>
    <div className="absolute inset-0"><div ref={container} className="h-full w-full bg-[#0b1724]"/></div>
    <div className="smart-map-controls absolute right-3 top-40 z-10 flex flex-col gap-1 p-2 sm:right-14 sm:top-4"><button aria-label={mode3d?'Switch to 2D':'Switch to 3D'} onClick={()=>setMode3d(v=>!v)}>{mode3d?'2D':'3D'}</button><button aria-label="Fullscreen map" onClick={()=>container.current?.parentElement?.parentElement?.requestFullscreen?.()}>Fullscreen</button><label>Height <input aria-label="Demand vertical scale" type="range" min="0.25" max="2" step="0.05" value={scale} onChange={event=>setScale(Number(event.target.value))}/></label><label>Opacity <input aria-label="Demand opacity" type="range" min="0.2" max="1" step="0.05" value={opacity} onChange={event=>setOpacity(Number(event.target.value))}/></label></div>
    <div className="pointer-events-none absolute left-5 top-44 hidden max-w-[210px] rounded bg-[#101e30ed] p-2 text-[10px] text-[#c2d6dd] xl:block">Height and color encode {metricLabel.toLowerCase()} pickups. Height is visual, not a building height.</div>
    <div className="pointer-events-none absolute inset-0 bg-gradient-to-b from-[#0b1220a8] via-transparent to-[#0b1220b5]"/>
    <div className="pointer-events-none absolute left-5 top-5 right-16 z-10 flex flex-wrap items-start justify-between gap-2"><div className="rounded-lg border border-[#365267] bg-[#101e30ed] px-4 py-3 backdrop-blur-sm"><div className="flex items-center gap-2 text-[10px] font-bold uppercase tracking-[.18em] text-[#6fe4d4]"><Layers3 size={14}/>Geospatial overview</div><div className="mt-1 font-display text-lg font-bold">{title}</div><div className="mt-1 text-[11px] text-[#9eb1c4]">{metricLabel} · {periodLabel}</div></div></div>
    {loading&&!engineError&&<div className="pointer-events-none absolute inset-0 z-20 flex items-center justify-center bg-[#0b1220c9] text-sm text-[#b3c8d6]">Loading map and TLC zones…</div>}
    {engineError&&features.length>0&&<div className="absolute inset-0 z-20"><ZoneSvgFallback features={features} selected={selectedZone} onSelect={id=>onSelect(id)} color={id=>{const v=zoneDemand.find(row=>row.locationId===id)?.pickups;return v===undefined?'#536273':`hsl(${190-130*v/Math.max(1,maximum)} 72% 42%)`}}/><div className="absolute left-4 top-4 rounded bg-[#101e30ed] p-2 text-xs">2D TLC fallback · {engineError}</div></div>}
    {engineError&&features.length===0&&<div className="absolute inset-0 z-20 flex items-center justify-center bg-[#0b1220ed] px-8 text-center text-sm text-[#f0b4ae]">{engineError}</div>}
    {!loading&&!engineError&&(styleError||tileError||geoError)&&<div role="status" className="pointer-events-none absolute left-5 right-16 top-32 z-20 max-w-[410px] rounded-lg border border-[#805d44] bg-[#2b2421ed] px-3 py-2 text-[11px] leading-5 text-[#f1c5a6]">{styleError&&<div>OpenFreeMap style unavailable. Local TLC boundaries remain interactive on a dark background.</div>}{tileError&&!styleError&&<div>Some OpenFreeMap tiles or map assets could not load. TLC boundaries remain interactive.</div>}{geoError&&<div>Local TLC GeoJSON unavailable. The basemap remains interactive, but zone selection is disabled.</div>}</div>}
    <div className="absolute bottom-6 left-5 z-10 max-w-[260px] rounded-xl border border-[#355064] bg-[#101e30f2] p-4 shadow-xl shadow-black/20"><div className="mb-3 flex items-center gap-2 text-[10px] font-bold uppercase tracking-[.16em] text-[#9cb4c7]"><Crosshair size={13}/>Selected zone</div>{selectedZone!==null?<><div className="font-display text-sm font-bold text-[#f1f5f9]">{geometry?.properties.Zone??selectedDemand?.name??`Zone ${selectedZone}`}</div><div className="mt-1 text-xs text-[#9eb1c4]">{geometry?.properties.Borough??selectedDemand?.borough} · TLC #{selectedZone}</div><div className="mt-3 border-t border-[#2c4354] pt-3 text-xs text-[#75e2d0]">{selectedDemand?.status==='missing'||!selectedDemand?'No demand record for this selected scope':`${selectedDemand.pickups.toLocaleString('en-US')} pickups · ${selectedDemand.status==='zero'?'verified zero demand':'verified'}`}</div><button className="mt-3 text-[11px] text-[#9eb1c4] underline hover:text-white" onClick={()=>onSelect(null)}>Clear selection</button></>:<p className="text-xs leading-5 text-[#a5b7c9]">Select a TLC zone to filter the dashboard and inspect its exact pickup total.</p>}</div>
    <div className="absolute bottom-6 right-4 z-10 hidden min-w-[185px] rounded-lg border border-[#355064] bg-[#101e30ed] p-3 text-[10px] text-[#b5c6d3] sm:block"><div className="font-bold uppercase tracking-[.13em] text-[#dce9f2]">Pickups · {periodLabel}</div>{maximum>0?<><div className="mt-2 h-2 rounded-sm bg-gradient-to-r from-[#0d6474] via-[#34d399] to-[#facc15]"/><div className="mt-1 flex justify-between tabular-nums"><span>1</span><span>{maximum.toLocaleString('en-US')}</span></div></>:<div className="mt-2 text-[#91a9ba]">No positive demand in scope</div>}<div className="mt-2 flex items-center gap-2"><span className="h-3 w-3 rounded-sm bg-[#235064]"/>0 pickups</div><div className="mt-1 flex items-center gap-2"><span className="h-3 w-3 rounded-sm border border-[#536273] bg-[#53627333]"/>No demand record</div>{(boroughFilter||selectedZone!==null)&&<div className="mt-1 flex items-center gap-2"><span className="h-3 w-3 rounded-sm bg-[#1b2b3a]"/>Outside filter</div>}</div>
    <Button variant="outline" size="icon" title="Reset map view" aria-label="Reset map view" className="absolute right-4 top-28 z-10" onClick={()=>mapRef.current?.flyTo({center:CENTER,zoom:10.15})}><RotateCcw size={15}/></Button>
    <div className="absolute left-5 top-32 z-10 hidden items-center gap-1.5 rounded-md bg-[#102b35d9] px-2 py-1 text-[10px] font-bold text-[#8ee4d8] sm:flex"><MapPin size={12}/>REAL TLC GEOMETRY</div>
  </section>
}
