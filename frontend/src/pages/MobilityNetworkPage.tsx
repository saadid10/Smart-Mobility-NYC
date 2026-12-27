import { lazy, Suspense, useCallback, useEffect, useMemo, useState } from 'react'
import { Bar, BarChart, CartesianGrid, ResponsiveContainer, Tooltip, XAxis, YAxis } from 'recharts'
import { Menu, Route, RotateCcw } from 'lucide-react'
import { Sidebar } from '../components/layout/Sidebar'
import { graphService } from '../services/graphService'
import type { GraphComponents, GraphCorridor, GraphEdges, GraphSummary, GraphVertex } from '../services/graphService'

const NetworkMap = lazy(() => import('../components/maps/NetworkMap').then(module => ({ default: module.NetworkMap })))
const fmt = (value: number) => value.toLocaleString('en-US')
const selectClass = 'h-10 rounded-lg border border-[#2b4055] bg-[#142235] px-3 text-xs font-semibold text-[#d6e6ee] focus:outline-none focus:ring-2 focus:ring-[#2dd4bf]'

function Panel({ title, note, children }: { title: string; note: string; children: React.ReactNode }) {
  return <section className="panel min-w-0 p-5"><h2 className="font-display text-lg font-bold text-[#edf6fb]">{title}</h2><p className="mt-1 text-xs leading-5 text-[#8fa7b9]">{note}</p><div className="mt-5">{children}</div></section>
}

export function MobilityNetworkPage() {
  const [menuOpen, setMenuOpen] = useState(false)
  const [summary, setSummary] = useState<GraphSummary | null>(null)
  const [vertices, setVertices] = useState<GraphVertex[]>([])
  const [pagerank, setPagerank] = useState<GraphVertex[]>([])
  const [corridors, setCorridors] = useState<GraphCorridor[]>([])
  const [components, setComponents] = useState<GraphComponents | null>(null)
  const [flows, setFlows] = useState<GraphEdges | null>(null)
  const [selectedZone, setSelectedZone] = useState<number | null>(null)
  const [direction, setDirection] = useState<'in' | 'out'>('out')
  const [topN, setTopN] = useState(20)
  const [loading, setLoading] = useState(true)
  const [flowLoading, setFlowLoading] = useState(true)
  const [error, setError] = useState<string | null>(null)
  const [flowError, setFlowError] = useState<string | null>(null)
  const [retry, setRetry] = useState(0)
  const selectZone = useCallback((id: number | null) => setSelectedZone(id), [])
  useEffect(() => {
    const controller = new AbortController()
    Promise.all([graphService.summary(controller.signal), graphService.vertices(controller.signal),
      graphService.pagerank(controller.signal), graphService.corridors(controller.signal),
      graphService.components(controller.signal)]).then(([a, b, c, d, e]) => {
      setSummary(a); setVertices(b.items); setPagerank(c.items); setCorridors(d.items); setComponents(e); setLoading(false)
    }).catch(reason => { if (reason instanceof DOMException && reason.name === 'AbortError') return; setError(reason instanceof Error ? reason.message : String(reason)); setLoading(false) })
    return () => controller.abort()
  }, [retry])
  useEffect(() => {
    const controller = new AbortController()
    graphService.edges(selectedZone, direction, topN, controller.signal).then(result => { setFlows(result); setFlowLoading(false); setFlowError(null) })
      .catch(reason => { if (reason instanceof DOMException && reason.name === 'AbortError') return; setFlowError(reason instanceof Error ? reason.message : String(reason)); setFlowLoading(false) })
    return () => controller.abort()
  }, [selectedZone, direction, topN, retry])
  const updateZone = useCallback((id: number | null) => { setFlowLoading(true); selectZone(id) }, [selectZone])
  const sortedZones = useMemo(() => [...vertices].sort((a, b) => a.name.localeCompare(b.name)), [vertices])
  const selected = vertices.find(item => item.id === selectedZone)
  const rankChart = pagerank.map(item => ({ name: item.name.length > 20 ? `${item.name.slice(0, 19)}…` : item.name, score: item.pagerank, id: item.id }))
  return <div className="min-h-screen bg-[#0b1220]"><Sidebar open={menuOpen} onClose={() => setMenuOpen(false)} /><div className="min-h-screen lg:pl-[258px]">
    <header className="flex h-[72px] items-center gap-4 border-b border-[#243549] px-5 sm:px-8"><button aria-label="Open menu" className="text-[#c1d4df] lg:hidden" onClick={() => setMenuOpen(true)}><Menu size={22} /></button><span className="text-xs font-semibold text-[#dceaf2]">Workspace / Mobility Network</span><span className="ml-auto hidden rounded-md border border-[#2b6a63] bg-[#12332f] px-2 py-1 text-[10px] font-bold text-[#75e6d5] sm:block">GRAPHX · OCTOBER 2026 ONLY</span></header>
    <main className="mx-auto max-w-[1750px] px-5 pb-12 pt-7 sm:px-8 xl:px-10">
      <div className="flex flex-wrap items-end justify-between gap-3"><div><div className="flex items-center gap-2 text-[10px] font-bold uppercase tracking-[.2em] text-[#58cfc3]"><Route size={14} /> NYC / NETWORK INTELLIGENCE</div><h1 className="font-display mt-2 text-3xl font-extrabold tracking-tight">Mobility Network</h1><p className="mt-2 text-sm text-[#91a8bb]">Directed Yellow Taxi origin–destination graph · October 2026 only</p></div><div className="rounded-lg border border-[#2b4055] bg-[#142235] px-3 py-2 text-xs font-bold text-[#85ead9]">263 TLC zones · EWR included</div></div>
      <p className="mt-4 rounded-lg border border-[#2d4a58] bg-[#122735] px-4 py-3 text-xs leading-5 text-[#a7c7cd]">GraphX statistics are fixed results from October 2026. Filters only select which existing connections are shown; they do not recalculate PageRank, degrees or connected components.</p>
      {error && <div role="alert" className="mt-5 rounded-lg border border-red-500/40 bg-red-500/10 p-4 text-sm text-red-200">{error} <button className="ml-3 underline" onClick={() => { setLoading(true); setError(null); setRetry(value => value + 1) }}>Retry</button></div>}
      {loading && <div role="status" className="panel mt-5 p-8 text-sm text-[#a8b9c8]">Loading validated GraphX exports…</div>}
      {!loading && summary && components && <>
        <div className="mt-5 grid grid-cols-2 gap-3 xl:grid-cols-4">{[
          ['TLC vertices', fmt(summary.statistics.vertices), '263 zones with geometry'],
          ['Directed OD edges', fmt(summary.statistics.edges), `${fmt(summary.statistics.self_loop_edges)} self-loops included`],
          ['Graph trips', fmt(summary.statistics.graph_trips), `${fmt(summary.statistics.self_loop_trips)} intra-zone trips`],
          ['Weak components', fmt(summary.statistics.weak_component_count), `${fmt(summary.statistics.isolated_vertex_count)} isolated vertices`],
        ].map(([label, value, detail]) => <article key={label} className="panel p-5"><div className="text-[10px] font-bold uppercase tracking-[.12em] text-[#8fa9bb]">{label}</div><div className="font-display mt-3 text-2xl font-extrabold text-[#ecf8f7]">{value}</div><div className="mt-1 text-[11px] text-[#7f9aab]">{detail}</div></article>)}</div>
        <div className="panel mt-4 flex flex-wrap items-end gap-3 p-4" aria-label="Network filters">
          <label className="text-[11px] text-[#a6bdcc]">TLC zone<div><select aria-label="TLC graph zone" className={`${selectClass} max-w-[260px]`} value={selectedZone ?? ''} onChange={event => updateZone(event.target.value ? Number(event.target.value) : null)}><option value="">Global top connections</option>{sortedZones.map(item => <option key={item.id} value={item.id}>{item.name} · #{item.id}</option>)}</select></div></label>
          <label className="text-[11px] text-[#a6bdcc]">Direction<div><select aria-label="Flow direction" className={selectClass} value={direction} disabled={selectedZone === null} onChange={event => { setFlowLoading(true); setDirection(event.target.value as 'in' | 'out') }}><option value="out">Outgoing</option><option value="in">Incoming</option></select></div></label>
          <label className="text-[11px] text-[#a6bdcc]">Visible connections<div><select aria-label="Top connections" className={selectClass} value={topN} onChange={event => { setFlowLoading(true); setTopN(Number(event.target.value)) }}>{[10, 20, 50, 100].map(value => <option key={value} value={value}>Top {value}</option>)}</select></div></label>
          <button className={`${selectClass} flex items-center gap-2`} onClick={() => { setFlowLoading(true); setSelectedZone(null); setDirection('out'); setTopN(20) }}><RotateCcw size={14} />Reset</button>
          <div className="ml-auto text-[11px] text-[#8fa7b9]">{flowLoading ? 'Updating flows…' : flows ? `${flows.visible_connections} of ${fmt(flows.available_connections)} connections shown · ${fmt(flows.visible_trips)} trips in visible lines` : 'No flows loaded'}</div>
        </div>
        {flowError && <div role="alert" className="mt-3 text-sm text-red-200">{flowError}</div>}
        <div className="mt-4 grid gap-4 xl:grid-cols-[minmax(0,1.65fr)_minmax(300px,1fr)]"><Suspense fallback={<div className="panel min-h-[490px] p-6 text-sm text-[#a8b9c8]">Loading map module…</div>}><NetworkMap flows={flows?.items ?? []} selectedZone={selectedZone} onSelect={updateZone} direction={direction} /></Suspense><Panel title={selected ? selected.name : 'Zone details'} note={selected ? `${selected.borough} · TLC #${selected.id} · GraphX global metrics` : 'Select a TLC zone on the map or in the filter.'}>{selected ? <><div className="grid grid-cols-2 gap-3">{[
          ['Incoming degree', fmt(selected.in_degree), 'distinct origins'], ['Outgoing degree', fmt(selected.out_degree), 'distinct destinations'],
          ['Incoming trips', fmt(selected.in_trips), 'volume, loops included'], ['Outgoing trips', fmt(selected.out_trips), 'volume, loops included'],
        ].map(([label, value, unit]) => <div key={label} className="rounded-lg border border-[#2b4055] bg-[#142235] p-3"><div className="text-[10px] uppercase tracking-wide text-[#8fa9bb]">{label}</div><div className="mt-2 text-lg font-bold text-[#7be8d8]">{value}</div><div className="text-[10px] text-[#7895a9]">{unit}</div></div>)}</div><div className="mt-4 space-y-2 border-t border-[#294155] pt-4 text-xs text-[#a9c0cd]"><div>PageRank topological: <strong className="text-[#e5f7f2]">{selected.pagerank.toFixed(6)}</strong></div><div>Weak component ID: <strong className="text-[#e5f7f2]">{selected.component_id}</strong></div><div>Self-loop trips: <strong className="text-[#e5f7f2]">{fmt(selected.loop_trips)}</strong></div>{selected.isolated && <div className="text-amber-200">Isolated vertex: no interzone connections.</div>}</div></> : <p className="text-sm leading-6 text-[#a7bbc9]">The graph includes all 263 TLC zones. Select one to inspect its global degree, trip volume, PageRank, component and top incoming or outgoing connections.</p>}</Panel></div>
        <div className="mt-4 grid gap-4 xl:grid-cols-2"><Panel title="Leading OD corridors" note="Globally ranked, directed, non-loop corridors from the validated GraphX export."><div className="max-h-[440px] space-y-1.5 overflow-auto">{corridors.map(item => <button key={`${item.src}-${item.dst}`} className="flex w-full items-center gap-3 rounded-lg border border-[#2b4055] p-2.5 text-left text-xs hover:border-[#2dd4bf] focus:outline-none focus:ring-2 focus:ring-[#2dd4bf]" onClick={() => { setFlowLoading(true); setSelectedZone(item.src); setDirection('out') }}><span className="w-5 text-[#7893a7]">{item.rank}</span><span className="min-w-0 flex-1 truncate text-[#dceaf2]">{item.src_zone} → {item.dst_zone}</span><strong className="text-[#7be8d8]">{fmt(item.trip_count)}</strong></button>)}</div></Panel>
          <Panel title="Topological PageRank" note="Unweighted directed centrality, not a ranking of trip volumes. Global scores remain fixed."><div className="h-[440px]"><ResponsiveContainer width="100%" height="100%"><BarChart data={rankChart} layout="vertical" margin={{ left: 8, right: 12 }}><CartesianGrid stroke="#263b50" horizontal={false} /><XAxis type="number" stroke="#849eb1" fontSize={11} domain={[0, 'auto']} /><YAxis type="category" dataKey="name" width={142} stroke="#849eb1" fontSize={10} /><Tooltip formatter={value => typeof value === 'number' ? value.toFixed(6) : String(value)} contentStyle={{ background: '#142235', border: '1px solid #365267' }} /><Bar dataKey="score" fill="#60a5fa" isAnimationActive={false} /></BarChart></ResponsiveContainer></div></Panel></div>
        <div className="mt-4 grid gap-4 xl:grid-cols-2"><Panel title="Degrees and trip volumes" note={selected ? 'Selected zone: degree counts distinct neighbors; strength counts trips.' : 'Select a zone to compare its incoming and outgoing measures.'}>{selected ? <div className="space-y-5"><div><div className="mb-2 text-[10px] font-bold uppercase tracking-wide text-[#8fa9bb]">Degrees · connections</div>{[['In', selected.in_degree], ['Out', selected.out_degree]].map(([label, value]) => <div key={label} className="mt-2 flex items-center gap-3 text-xs"><span className="w-7 text-[#c3d6df]">{label}</span><div className="h-2 flex-1 rounded bg-[#263d4d]"><div className="h-2 rounded bg-[#60a5fa]" style={{ width: `${Number(value) / Math.max(selected.in_degree, selected.out_degree, 1) * 100}%` }} /></div><strong>{value}</strong></div>)}</div><div><div className="mb-2 text-[10px] font-bold uppercase tracking-wide text-[#8fa9bb]">Strengths · trips</div>{[['In', selected.in_trips], ['Out', selected.out_trips]].map(([label, value]) => <div key={label} className="mt-2 flex items-center gap-3 text-xs"><span className="w-7 text-[#c3d6df]">{label}</span><div className="h-2 flex-1 rounded bg-[#263d4d]"><div className="h-2 rounded bg-[#2dd4bf]" style={{ width: `${Number(value) / Math.max(selected.in_trips, selected.out_trips, 1) * 100}%` }} /></div><strong>{fmt(Number(value))}</strong></div>)}</div></div> : <div className="text-sm text-[#a7bbc9]">No zone selected.</div>}</Panel><Panel title="Weak components" note="Direction ignored for connectivity; these are not communities or strongly connected components."><div className="grid grid-cols-3 gap-3 sm:grid-cols-6">{components.items.map(item => <div key={item.component_id} className="rounded-lg border border-[#2b4055] bg-[#142235] p-3 text-center"><div className="text-[10px] text-[#8fa9bb]">ID {item.component_id}</div><div className="mt-2 text-xl font-bold text-[#7be8d8]">{item.size}</div><div className="text-[10px] text-[#7895a9]">zones</div></div>)}</div><div className="mt-4 text-xs text-[#a7bbc9]">Isolated TLC IDs: {components.isolated_vertex_ids.join(', ')}. They remain in the vertex set and have no interzone flows.</div></Panel></div>
        <footer className="mt-5 text-[11px] leading-5 text-[#7892a5]">Source: {summary.source.source_export} · {summary.source.source_analysis}. October 2026 only; all GraphX metrics were computed previously.</footer>
      </>}
    </main></div></div>
}
