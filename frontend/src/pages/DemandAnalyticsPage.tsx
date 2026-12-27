import { lazy, Suspense, useCallback, useEffect, useMemo, useState } from 'react'
import { Bar, BarChart, CartesianGrid, Line, LineChart, ResponsiveContainer, Tooltip, XAxis, YAxis } from 'recharts'
import { CalendarDays, ChartNoAxesCombined, Menu, RotateCcw } from 'lucide-react'
import { Sidebar } from '../components/layout/Sidebar'
import { asMapDemand, getSeasonalAnalytics } from '../services/seasonalDemandService'
import type { MonthSelection, SeasonalAnalytics, SeasonalFilters } from '../services/seasonalDemandService'
import type { Borough } from '../types/dashboard'

const DemandMap = lazy(() => import('../components/maps/DemandMap').then(module => ({ default: module.DemandMap })))
const MONTHS: { value: MonthSelection; label: string }[] = [
  { value: 'all', label: 'Four selected months' }, { value: '2026-01', label: 'January 2026' },
  { value: '2026-04', label: 'April 2026' }, { value: '2026-07', label: 'July 2026' },
  { value: '2026-10', label: 'October 2026' },
]
const BOROUGHS: Borough[] = ['Manhattan', 'Queens', 'Brooklyn', 'Bronx', 'Staten Island', 'EWR']
const DAYS = ['Mon', 'Tue', 'Wed', 'Thu', 'Fri', 'Sat', 'Sun']
const fmt = (value: number) => value.toLocaleString('en-US')
const axis = (value: number) => value >= 1_000_000 ? `${(value / 1_000_000).toFixed(1)}m` : value >= 1000 ? `${Math.round(value / 1000)}k` : String(value)
const tip = (value: unknown) => typeof value === 'number' ? `${fmt(value)} pickups` : String(value ?? 'Unavailable')
const selectClass = 'h-10 rounded-lg border border-[#2b4055] bg-[#142235] px-3 text-xs font-semibold text-[#d6e6ee] focus:outline-none focus:ring-2 focus:ring-[#2dd4bf]'

function Panel({ title, subtitle, children }: { title: string; subtitle: string; children: React.ReactNode }) {
  return <section className="panel min-w-0 p-5"><h2 className="font-display text-lg font-bold text-[#edf6fb]">{title}</h2><p className="mt-1 text-xs leading-5 text-[#8fa7b9]">{subtitle}</p><div className="mt-5">{children}</div></section>
}

export function DemandAnalyticsPage() {
  const [menuOpen, setMenuOpen] = useState(false)
  const [filters, setFilters] = useState<SeasonalFilters>({ month: 'all' })
  const [data, setData] = useState<SeasonalAnalytics | null>(null)
  const [loading, setLoading] = useState(true)
  const [error, setError] = useState<string | null>(null)
  const [refresh, setRefresh] = useState(0)
  const changeFilters = useCallback((update: (current: SeasonalFilters) => SeasonalFilters) => {
    setLoading(true); setError(null); setFilters(update)
  }, [])
  const selectZone = useCallback((id: number | null) => changeFilters(current => ({ ...current, zoneId: id ?? undefined, borough: undefined })), [changeFilters])
  useEffect(() => {
    const controller = new AbortController()
    getSeasonalAnalytics(filters, controller.signal).then(result => { setData(result); setLoading(false) }).catch(reason => {
      if (reason instanceof DOMException && reason.name === 'AbortError') return
      setError(reason instanceof Error ? reason.message : String(reason)); setData(null); setLoading(false)
    })
    return () => controller.abort()
  }, [filters, refresh])
  const mapDemand = useMemo(() => data ? asMapDemand(data) : [], [data])
  const periodLabel = filters.month === 'all' ? 'Jan · Apr · Jul · Oct 2026' : MONTHS.find(item => item.value === filters.month)?.label ?? filters.month
  const monthChart = data?.months.map(item => ({ label: item.month.slice(5), pickups: item.pickups, dailyAverage: item.daily_average ?? 0 })) ?? []
  const dailyChart: { date: string; pickups: number | null }[] = []
  for (const point of data?.daily ?? []) {
    if (dailyChart.length && dailyChart[dailyChart.length - 1].date.slice(0, 7) !== point.date.slice(0, 7)) dailyChart.push({ date: '', pickups: null })
    dailyChart.push(point)
  }
  const heatMax = Math.max(1, ...(data?.heatmap.map(item => item.pickups ?? 0) ?? []))
  const set = (changes: Partial<SeasonalFilters>) => changeFilters(current => ({ ...current, ...changes }))
  return <div className="min-h-screen bg-[#0b1220]"><Sidebar open={menuOpen} onClose={() => setMenuOpen(false)} /><div className="min-h-screen lg:pl-[258px]">
    <header className="flex h-[72px] items-center gap-4 border-b border-[#243549] px-5 sm:px-8"><button aria-label="Open menu" className="text-[#c1d4df] lg:hidden" onClick={() => setMenuOpen(true)}><Menu size={22} /></button><span className="text-xs font-semibold text-[#dceaf2]">Workspace / Demand Analytics</span><span className="ml-auto hidden rounded-md border border-[#2b6a63] bg-[#12332f] px-2 py-1 text-[10px] font-bold text-[#75e6d5] sm:block">HISTORICAL · FOUR SELECTED MONTHS</span></header>
    <main className="mx-auto max-w-[1750px] px-5 pb-12 pt-7 sm:px-8 xl:px-10">
      <div className="flex flex-wrap items-end justify-between gap-4"><div><div className="flex items-center gap-2 text-[10px] font-bold uppercase tracking-[.2em] text-[#58cfc3]"><ChartNoAxesCombined size={14} /> NYC / DEMAND INTELLIGENCE</div><h1 className="font-display mt-2 text-3xl font-extrabold tracking-tight">Demand Analytics</h1><p className="mt-2 text-sm text-[#91a8bb]">Eligible geographic Yellow Taxi pickups · 263 TLC zones · New York civil time</p></div><div className="flex items-center gap-2 text-xs text-[#8fa7b9]"><CalendarDays size={15} />{periodLabel}</div></div>
      <div className="panel mt-6 flex flex-wrap items-end gap-3 p-4" aria-label="Demand filters">
        <label className="text-[11px] text-[#a6bdcc]">Period<div><select aria-label="Period" className={selectClass} value={filters.month} onChange={event => changeFilters(() => ({ month: event.target.value as MonthSelection }))}>{MONTHS.map(item => <option key={item.value} value={item.value}>{item.label}</option>)}</select></div></label>
        <label className="text-[11px] text-[#a6bdcc]">Borough<div><select aria-label="Borough" className={selectClass} value={filters.borough ?? ''} onChange={event => changeFilters(current => ({ ...current, borough: event.target.value as Borough || undefined, zoneId: undefined }))}><option value="">All boroughs</option>{BOROUGHS.map(item => <option key={item}>{item}</option>)}</select></div></label>
        <label className="text-[11px] text-[#a6bdcc]">Zone ID<div><input aria-label="TLC zone ID" className={`${selectClass} w-24`} type="number" min="1" max="263" value={filters.zoneId ?? ''} onChange={event => changeFilters(current => ({ ...current, zoneId: event.target.value ? Number(event.target.value) : undefined, borough: undefined }))} placeholder="All" /></div></label>
        <label className="text-[11px] text-[#a6bdcc]">From<div><input aria-label="From date" type="date" min="2026-01-01" max="2026-10-31" value={filters.startDate ?? ''} onChange={event => set({ startDate: event.target.value || undefined })} className={selectClass} /></div></label>
        <label className="text-[11px] text-[#a6bdcc]">To<div><input aria-label="To date" type="date" min="2026-01-01" max="2026-10-31" value={filters.endDate ?? ''} onChange={event => set({ endDate: event.target.value || undefined })} className={selectClass} /></div></label>
        <label className="text-[11px] text-[#a6bdcc]">Hour<div><select aria-label="Local hour" className={selectClass} value={filters.hour ?? ''} onChange={event => set({ hour: event.target.value ? Number(event.target.value) : undefined })}><option value="">All hours</option>{Array.from({ length: 24 }, (_, hour) => <option key={hour} value={hour}>{String(hour).padStart(2, '0')}:00</option>)}</select></div></label>
        <button className={`${selectClass} flex items-center gap-2`} onClick={() => changeFilters(() => ({ month: 'all' }))}><RotateCcw size={14} />Reset</button>
      </div>
      <p className="mt-2 text-[11px] text-[#7892a5]">Dates in unobserved months yield no data. The four months are independent periods, not full-year coverage.</p>
      {error && <div role="alert" className="mt-5 rounded-lg border border-red-500/40 bg-red-500/10 p-4 text-sm text-red-200">{error} <button className="ml-3 underline" onClick={() => { setLoading(true); setError(null); setRefresh(value => value + 1) }}>Retry</button></div>}
      {loading && <div role="status" className="panel mt-5 p-4 text-sm text-[#a8b9c8]">{data ? 'Updating demand filters…' : 'Loading validated hourly aggregates…'}</div>}
      {!loading && data && data.kpi.zone_hours === 0 && <div role="status" className="panel mt-5 p-8 text-sm text-[#a8b9c8]">No observed zone-hours match these filters. This is unavailable coverage, not measured zero demand.</div>}
      {data && data.kpi.zone_hours > 0 && <div aria-busy={loading} className={loading ? 'pointer-events-none opacity-40' : undefined}>
        <div className="mt-5 grid grid-cols-2 gap-3 xl:grid-cols-4">{[
          ['Eligible pickups', fmt(data.kpi.total_pickups), 'Sum over selected zone-hours'],
          ['Daily average', data.kpi.daily_average === null ? '—' : fmt(Math.round(data.kpi.daily_average)), `${data.kpi.observed_days} observed days`],
          ['TLC zones', fmt(data.kpi.geographic_zones), 'Geographic grid coverage'],
          ['Zero-demand hours', fmt(data.kpi.zero_demand_zone_hours), `of ${fmt(data.kpi.zone_hours)} zone-hours`],
        ].map(([label, value, detail]) => <article className="panel p-5" key={label}><div className="text-[10px] font-bold uppercase tracking-[.12em] text-[#8fa9bb]">{label}</div><div className="font-display mt-3 text-2xl font-extrabold text-[#ecf8f7]">{value}</div><div className="mt-1 text-[11px] text-[#7f9aab]">{detail}</div></article>)}</div>
        <div className="mt-4 grid gap-4 xl:grid-cols-[minmax(0,1.65fr)_minmax(300px,1fr)]"><Suspense fallback={<div className="panel min-h-[490px] p-6 text-sm text-[#a8b9c8]">Loading TLC map…</div>}><DemandMap selectedZone={filters.zoneId ?? null} onSelect={selectZone} zoneDemand={mapDemand} boroughFilter={filters.borough} periodLabel={periodLabel} /></Suspense><Panel title="Top pickup zones" subtitle="Ranking within the same filters as the map and KPI."><div className="space-y-2">{data.top_zones.map((item, index) => <button key={item.location_id} onClick={() => selectZone(item.location_id)} className="flex w-full items-center gap-3 rounded-lg border border-[#2b4055] p-2 text-left hover:border-[#2dd4bf] focus:outline-none focus:ring-2 focus:ring-[#2dd4bf]"><span className="w-6 text-xs text-[#7b98ab]">{index + 1}</span><span className="min-w-0 flex-1 truncate text-xs text-[#dceaf2]">{item.name} <span className="text-[#7291a5]">· {item.borough}</span></span><span className="text-xs font-bold tabular-nums text-[#7be8d8]">{fmt(item.pickups)}</span></button>)}</div></Panel></div>
        <div className="mt-4 grid gap-4 xl:grid-cols-2"><Panel title="Daily demand" subtitle="Eligible pickups per observed calendar day; line breaks mark unobserved months."><div className="h-72"><ResponsiveContainer width="100%" height="100%"><LineChart data={dailyChart}><CartesianGrid stroke="#263b50" vertical={false} /><XAxis dataKey="date" tickFormatter={value => String(value).slice(5)} minTickGap={28} stroke="#849eb1" fontSize={11} /><YAxis tickFormatter={axis} width={55} stroke="#849eb1" fontSize={11} domain={[0, 'auto']} /><Tooltip formatter={tip} contentStyle={{ background: '#142235', border: '1px solid #365267' }} /><Line type="monotone" dataKey="pickups" stroke="#2dd4bf" dot={false} strokeWidth={2} isAnimationActive={false} /></LineChart></ResponsiveContainer></div></Panel>
          <Panel title="Hourly demand profile" subtitle="Sum of pickups by New York local hour across observed dates."><div className="h-72"><ResponsiveContainer width="100%" height="100%"><BarChart data={data.hourly}><CartesianGrid stroke="#263b50" vertical={false} /><XAxis dataKey="hour" stroke="#849eb1" fontSize={11} /><YAxis tickFormatter={axis} width={55} stroke="#849eb1" fontSize={11} /><Tooltip formatter={tip} contentStyle={{ background: '#142235', border: '1px solid #365267' }} /><Bar dataKey="pickups" fill="#2dd4bf" isAnimationActive={false} /></BarChart></ResponsiveContainer></div></Panel></div>
        <div className="mt-4 grid gap-4 xl:grid-cols-2"><Panel title="Month comparison" subtitle="Totals and daily averages use only observed days in the selected period."><div className="h-72"><ResponsiveContainer width="100%" height="100%"><BarChart data={monthChart}><CartesianGrid stroke="#263b50" vertical={false} /><XAxis dataKey="label" stroke="#849eb1" fontSize={11} /><YAxis yAxisId="total" tickFormatter={axis} width={55} stroke="#849eb1" fontSize={11} /><YAxis yAxisId="daily" orientation="right" tickFormatter={axis} width={55} stroke="#849eb1" fontSize={11} /><Tooltip formatter={tip} contentStyle={{ background: '#142235', border: '1px solid #365267' }} /><Bar yAxisId="total" dataKey="pickups" name="Total pickups" fill="#2dd4bf" isAnimationActive={false} /><Bar yAxisId="daily" dataKey="dailyAverage" name="Daily average" fill="#60a5fa" isAnimationActive={false} /></BarChart></ResponsiveContainer></div></Panel>
          <Panel title="Hour × weekday" subtitle="Monday first; grey cells indicate weekdays absent from the selected dates or hours outside the filter."><div className="overflow-x-auto"><div className="grid min-w-[610px] grid-cols-[42px_repeat(24,minmax(20px,1fr))] gap-1 text-[9px]"><span />{Array.from({ length: 24 }, (_, h) => <span key={h} className="text-center text-[#7994a7]">{h}</span>)}{DAYS.map((day, d) => <div key={day} className="contents"><span className="self-center text-[#9eb5c3]">{day}</span>{Array.from({ length: 24 }, (_, h) => { const cell = data.heatmap.find(item => item.weekday === d && item.hour === h); const value = cell?.pickups ?? null; const label = filters.hour !== undefined && h !== filters.hour ? 'Outside hour filter' : value === null ? 'Unavailable' : `${fmt(value)} pickups`; return <div key={h} title={`${day} ${h}:00 · ${label}`} className="h-7 rounded-sm border border-[#294155]" style={{ background: value === null ? '#344052' : `rgba(45,212,191,${0.12 + 0.88 * value / heatMax})` }} /> })}</div>)}</div></div></Panel></div>
        <div className="mt-4 grid gap-4 xl:grid-cols-2"><Panel title="Weekday / weekend" subtitle="Daily averages account for the number of observed dates."><div className="grid grid-cols-2 gap-3">{data.day_type.map(item => <div key={item.type} className="rounded-lg border border-[#2b4055] bg-[#142235] p-4"><div className="text-xs font-bold capitalize text-[#cfe4e8]">{item.type}</div><div className="mt-3 text-xl font-bold text-[#7be8d8]">{fmt(item.pickups)}</div><div className="mt-1 text-xs text-[#93aebe]">{item.days} days · {item.daily_average === null ? '—' : fmt(Math.round(item.daily_average))} / day</div></div>)}</div></Panel><Panel title="Borough ranking" subtitle="Eligible pickups by TLC borough, including EWR."><div className="space-y-2">{data.borough_demand.map(item => <div key={item.borough} className="flex justify-between border-b border-[#294155] pb-2 text-xs"><span className="text-[#d5e6ed]">{item.borough} <span className="text-[#7692a6]">· {item.zones} zones</span></span><span className="font-bold text-[#7be8d8]">{fmt(item.pickups)}</span></div>)}</div></Panel></div>
        <footer className="mt-5 text-[11px] leading-5 text-[#7892a5]">Source: {data.source.dataset} · {data.source.manifest} · {data.scope.timezone} · API scan {data.elapsed_ms.toFixed(0)} ms. Four selected months only.</footer>
      </div>}
    </main></div></div>
}
