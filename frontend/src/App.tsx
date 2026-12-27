import { lazy, Suspense, useEffect, useState } from 'react'

const OverviewPage = lazy(() => import('./pages/OverviewPage').then(module => ({default:module.OverviewPage})))
const DemandAnalyticsPage = lazy(() => import('./pages/DemandAnalyticsPage').then(module => ({default:module.DemandAnalyticsPage})))
const MobilityNetworkPage = lazy(() => import('./pages/MobilityNetworkPage').then(module => ({default:module.MobilityNetworkPage})))
const AIForecastingPage = lazy(() => import('./pages/AIForecastingPage').then(module => ({default:module.AIForecastingPage})))
const StreamingMonitorPage = lazy(() => import('./pages/StreamingMonitorPage').then(module => ({default:module.StreamingMonitorPage})))

export default function App() {
  const [route,setRoute]=useState(window.location.hash)
  useEffect(()=>{const update=()=>setRoute(window.location.hash);window.addEventListener('hashchange',update);return()=>window.removeEventListener('hashchange',update)},[])
  const page=route==='#/demand'?<DemandAnalyticsPage/>:route==='#/network'?<MobilityNetworkPage/>:route==='#/forecasting'?<AIForecastingPage/>:route==='#/streaming'?<StreamingMonitorPage/>:<OverviewPage/>
  return <Suspense fallback={<div role="status" className="flex min-h-screen items-center justify-center bg-[#0b1220] text-sm text-[#a9c1d0]">Loading Smart Mobility page…</div>}>{page}</Suspense>
}
