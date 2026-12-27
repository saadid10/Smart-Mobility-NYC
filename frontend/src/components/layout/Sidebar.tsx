import { Activity, ArrowUpRight, BrainCircuit, ChartNoAxesCombined, CircleDot, LayoutDashboard, Radio, Route, X } from 'lucide-react'
import { cn } from '../../lib/utils'

const nav = [
  { label: 'Overview', icon: LayoutDashboard, href: '#/overview' },
  { label: 'Demand Analytics', icon: ChartNoAxesCombined, href: '#/demand' },
  { label: 'Mobility Network', icon: Route, href: '#/network' },
  { label: 'AI Forecasting', icon: BrainCircuit, href: '#/forecasting' },
  { label: 'Streaming Monitor', icon: Radio, href: '#/streaming' },
]

export function Sidebar({ open, onClose }: { open: boolean; onClose: () => void }) {
  const current = window.location.hash === '#/demand' ? '#/demand' : window.location.hash === '#/network' ? '#/network' : window.location.hash === '#/forecasting' ? '#/forecasting' : window.location.hash === '#/streaming' ? '#/streaming' : '#/overview'
  return <>
    {open && <button aria-label="Close navigation" className="fixed inset-0 z-30 bg-black/60 lg:hidden" onClick={onClose} />}
    <aside className={cn('fixed inset-y-0 left-0 z-40 flex w-[258px] flex-col border-r border-[#243549] bg-[#111c2e] transition-transform lg:translate-x-0', open ? 'translate-x-0' : '-translate-x-full')}>
      <div className="flex h-[90px] items-center gap-3 border-b border-[#243549] px-6">
        <div className="flex h-10 w-10 items-center justify-center rounded-xl border border-[#2e746f] bg-[#123d40] text-[#2dd4bf]"><Activity size={22} strokeWidth={2.1} /></div>
        <div><div className="font-display text-[15px] font-extrabold tracking-[-.04em]">Smart<span className="text-[#2dd4bf]">Mobility</span></div><div className="mt-0.5 text-[10px] font-bold uppercase tracking-[.19em] text-[#68829d]">NYC Intelligence</div></div>
        <button className="ml-auto text-[#94a3b8] lg:hidden" aria-label="Close menu" onClick={onClose}><X size={19} /></button>
      </div>
      <div className="px-4 pt-8"><div className="px-3 text-[10px] font-bold uppercase tracking-[.2em] text-[#5f748e]">Workspace</div><nav className="mt-4 space-y-1.5" aria-label="Main navigation">{nav.map(({ label, icon: Icon, href }) => {
        const active = href === current
        const classes = cn('group flex h-11 w-full items-center gap-2 rounded-lg px-3 text-left text-[12px] font-semibold transition-colors', active ? 'border border-[#2c665f] bg-[#17403f] text-[#7be8d8]' : href ? 'text-[#a9bed0] hover:bg-[#1b3044] hover:text-white' : 'text-[#8094ab] opacity-65')
        return href ? <a key={label} href={href} onClick={onClose} aria-current={active ? 'page' : undefined} className={classes}><Icon size={18} strokeWidth={1.8} /><span className="min-w-0 flex-1 whitespace-nowrap">{label}</span>{active && <span className="h-1.5 w-1.5 rounded-full bg-[#2dd4bf]" />}</a> : <button key={label} type="button" disabled title={`${label} — coming soon`} className={classes}><Icon size={18} strokeWidth={1.8} /><span className="min-w-0 flex-1 whitespace-nowrap">{label}</span><span className="text-[9px] font-bold uppercase tracking-wide text-[#68819b]">Soon</span></button>
      })}</nav></div>
      <div className="mt-auto px-4 pb-5"><div className="rounded-xl border border-[#2b4357] bg-[#16283b] p-4"><div className="flex items-center justify-between text-[#81a6b4]"><CircleDot size={17} /><ArrowUpRight size={14} /></div><div className="mt-4 font-display text-[12px] font-bold text-[#e7f2fa]">Research preview</div><p className="mt-1 text-[11px] leading-5 text-[#8ca2b8]">Historical NYC taxi insights across four selected months.</p></div><div className="mt-5 flex items-center gap-2 px-2 text-[11px] text-[#62788f]"><span className="h-2 w-2 rounded-full bg-[#2dd4bf]" />Jan · Apr · Jul · Oct 2026</div></div>
    </aside>
  </>
}
