/** Visual smoke test using read-only saved exports when the Python backend is unavailable. */
import { chromium } from 'playwright'
import { asyncBufferFromFile, parquetReadObjects } from 'hyparquet'
import { globSync, readFileSync, mkdirSync } from 'node:fs'
import { resolve } from 'node:path'

const root = resolve('..')
const output = resolve('../artifacts/step9C1')
mkdirSync(output, { recursive: true })
const json = path => JSON.parse(readFileSync(path, 'utf8').replace(/^\uFEFF/, ''))
const geo = json(resolve(root, 'frontend/public/taxi_zones_4326.geojson'))
const references = new Map(geo.features.map(f => [Number(f.properties.LocationID), f.properties]))
const metrics = json(resolve(root, 'data/processed/step8e_v1/metrics.json'))
const protocol = json(resolve(root, 'data/processed/step8e_v1/protocol_frozen.json'))
const graphSummary = json(globSync(resolve(root, 'data/processed/graph/2026-10/analysis-*/graph_summary.json'))[0])
const readParquet = async pattern => (await Promise.all(globSync(pattern).map(async path => parquetReadObjects({ file: await asyncBufferFromFile(path) })))).flat()
const forecastRows = await readParquet(resolve(root, 'data/processed/step8e_v1/predictions/jan_apr_LR/test/*.parquet'))
const graphRows = await readParquet(resolve(root, 'data/processed/graph/2026-10/*/edges_od.parquet/*.parquet'))
const vertexRows = await readParquet(resolve(root, 'data/processed/graph/2026-10/analysis-*/vertex_metrics.parquet/*.parquet'))
const demandRows = await readParquet(resolve(root, 'data/processed/hourly_demand_2026_seasons_v1.parquet/year=2026/month=7/*.parquet'))
const octoberRows = await readParquet(resolve(root, 'data/processed/hourly_demand.parquet/*.parquet'))
const legacyPredictions = await readParquet(resolve(root, 'data/processed/ml_predictions.parquet/*.parquet'))
const numeric = value => typeof value === 'bigint' ? Number(value) : value
const date = value => value instanceof Date ? value.toISOString().slice(0, 16) : String(value).slice(0, 16)

function aggregate(rows, policy) {
  const n = rows.length
  if (!n) return { n: 0, mae: null, rmse: null, r2: null, bias: null, actual_total: 0, predicted_total: 0, negative_count: 0, negative_fraction: null, under_count: 0 }
  let actual = 0, predicted = 0, absolute = 0, square = 0, error = 0, ySquare = 0, negatives = 0, under = 0
  for (const row of rows) { const y = Number(row.label), p = Number(policy === 'clipped' ? row.prediction_clipped : row.prediction), delta = p-y; actual += y; predicted += p; absolute += Math.abs(delta); square += delta*delta; error += delta; ySquare += y*y; negatives += row.prediction < 0 ? 1 : 0; under += delta < 0 ? 1 : 0 }
  const sst = ySquare - actual*actual/n
  return { n, mae: absolute/n, rmse: Math.sqrt(square/n), r2: sst > 0 ? 1-square/sst : null, bias: error/n, actual_total: actual, predicted_total: predicted, negative_count: negatives, negative_fraction: negatives/n, under_count: under }
}
function groups(rows, key, policy, field) {
  const by = new Map()
  for (const row of rows) { const id = key(row); if (!by.has(id)) by.set(id, []); by.get(id).push(row) }
  return [...by].sort(([a], [b]) => String(a).localeCompare(String(b))).map(([id, group]) => ({ [field]: id, ...aggregate(group, policy) }))
}
function forecastAnalysis(url) {
  const q = url.searchParams, policy = q.get('policy') || 'raw', granularity = q.get('granularity') || 'hour'
  const rows = forecastRows.filter(row => (!q.has('zone_id') || Number(row.PULocationID) === Number(q.get('zone_id'))) && (!q.has('borough') || row.Borough === q.get('borough')) && (!q.has('start_date') || date(row.pickup_hour) >= q.get('start_date')) && (!q.has('end_date') || date(row.pickup_hour) <= q.get('end_date') + 'T23'))
  return { source: { artifact: 'data/processed/step8e_v1/predictions/jan_apr_LR/test', protocol: 'rolling_one_step_ahead', timezone: 'America/New_York', scope: '2026-07-20 to 2026-07-31' }, metrics: aggregate(rows, policy),
    series: groups(rows, row => granularity === 'hour' ? date(row.pickup_hour) : date(row.pickup_hour).slice(0, 10), policy, 'time'),
    zones: groups(rows, row => Number(row.PULocationID), policy, 'zone_id').map(row => ({ ...row, borough: references.get(row.zone_id)?.Borough })),
    boroughs: groups(rows, row => row.Borough, policy, 'borough'), hours: groups(rows, row => row.hour, policy, 'hour'),
    demand_bands: ['zero', '1–99', '100–249', '250+'].map(band => ({ band, ...aggregate(rows.filter(row => row.label === 0 ? band === 'zero' : row.label < 100 ? band === '1–99' : row.label < 250 ? band === '100–249' : band === '250+'), policy) })), residual_histogram: [] }
}
const vertices = vertexRows.map(row => ({ id: Number(row.id), name: row.Zone, borough: row.Borough, lon: references.get(Number(row.id))?.centroid_lon, lat: references.get(Number(row.id))?.centroid_lat, in_degree: row.in_degree, out_degree: row.out_degree, in_trips: numeric(row.in_strength), out_trips: numeric(row.out_strength), loop_trips: numeric(row.self_loop_trips), pagerank: row.pagerank_topology, component_id: numeric(row.component_id), isolated: row.is_isolated }))
const edges = graphRows.filter(row => !row.is_self_loop).map(row => { const src = Number(row.src), dst = Number(row.dst), a = references.get(src), b = references.get(dst); return { src, dst, src_name: a?.Zone, dst_name: b?.Zone, src_borough: a?.Borough, dst_borough: b?.Borough, src_lon: a?.centroid_lon, src_lat: a?.centroid_lat, dst_lon: b?.centroid_lon, dst_lat: b?.centroid_lat, trip_count: numeric(row.trip_count), is_self_loop: false } }).filter(row => Number.isFinite(row.src_lon) && Number.isFinite(row.dst_lon)).sort((a, b) => b.trip_count-a.trip_count)
function demandAnalysis(url) {
  const q = url.searchParams
  const rows = demandRows.filter(row => (!q.has('zone_id') || Number(row.PULocationID) === Number(q.get('zone_id'))) && (!q.has('borough') || row.Borough === q.get('borough')) && (!q.has('hour') || row.hour === Number(q.get('hour'))))
  const zones = new Map(), daily = new Map(), hourly = new Map(), boroughs = new Map()
  let total = 0, zero = 0
  for (const row of rows) { const n = Number(row.pickup_count), id = Number(row.PULocationID), d = date(row.pickup_hour).slice(0,10); total += n; zero += n === 0 ? 1 : 0; zones.set(id, (zones.get(id)||0)+n); daily.set(d,(daily.get(d)||0)+n); hourly.set(row.hour,(hourly.get(row.hour)||0)+n); boroughs.set(row.Borough,(boroughs.get(row.Borough)||0)+n) }
  const zone_demand = [...zones].map(([id,pickups]) => ({ location_id:id, name:references.get(id)?.Zone, borough:references.get(id)?.Borough, pickups, status:pickups ? 'available':'zero' }))
  return { scope:{timezone:'America/New_York'}, source:{dataset:'data/processed/hourly_demand_2026_seasons_v1.parquet',manifest:'saved export'}, kpi:{total_pickups:total,zone_hours:rows.length,geographic_zones:263,zero_demand_zone_hours:zero,observed_days:daily.size,daily_average:total/daily.size}, daily:[...daily].map(([date,pickups])=>({date,pickups})),hourly:[...hourly].map(([hour,pickups])=>({hour,pickups})),months:[{month:'2026-07',pickups:total,days:daily.size,daily_average:total/daily.size}],heatmap:[],zone_demand,top_zones:[...zone_demand].sort((a,b)=>b.pickups-a.pickups).slice(0,10),borough_demand:[...boroughs].map(([borough,pickups])=>({borough,pickups,zones:zone_demand.filter(z=>z.borough===borough).length})),day_type:[],elapsed_ms:0 }
}
function overviewAnalysis(url) {
  const q=url.searchParams,start=q.get('start_date')||'2026-10-01',end=q.get('end_date')||'2026-10-31'
  const rows=octoberRows.filter(row=>{const day=date(row.pickup_date).slice(0,10);return day>=start&&day<=end&&(!q.has('zone_id')||Number(row.PULocationID)===Number(q.get('zone_id')))&&(!q.has('borough')||row.Borough===q.get('borough'))&&(!q.has('hour')||row.hour===Number(q.get('hour')))})
  const zones=new Map(),hourly=Array.from({length:24},(_,hour)=>({hour,pickups:0})),boroughs=new Map()
  for(const row of rows){const id=Number(row.PULocationID),count=Number(row.pickup_count);zones.set(id,(zones.get(id)||0)+count);hourly[row.hour].pickups+=count;boroughs.set(row.Borough,(boroughs.get(row.Borough)||0)+count)}
  const zone_demand=[...zones].map(([id,pickups])=>({location_id:id,name:references.get(id)?.Zone,borough:references.get(id)?.Borough,pickups,status:pickups?'available':'zero'})).sort((a,b)=>b.pickups-a.pickups)
  const forecastRowsLegacy=legacyPredictions.filter(row=>row.split==='test'),n=forecastRowsLegacy.length
  let sum=0,sq=0,abs=0,y2=0
  for(const row of forecastRowsLegacy){const y=Number(row.actual_pickup_count),p=Number(row.pred_best_model),delta=p-y;sum+=y;y2+=y*y;sq+=delta*delta;abs+=Math.abs(delta)}
  const stamps=forecastRowsLegacy.map(row=>`${date(row.pickup_date).slice(0,10)}T${String(row.hour).padStart(2,'0')}:00:00`).sort()
  const sst=y2-sum*sum/n,forecast={model:forecastRowsLegacy[0]?.model_name||'GBT',split:'test',mae:abs/n,rmse:Math.sqrt(sq/n),r2:sst?1-sq/sst:null,count:n,start_local_hour:stamps[0],end_local_hour:stamps.at(-1),timezone:'America/New_York'}
  const peak=[...hourly].sort((a,b)=>b.pickups-a.pickups)[0]
  const period={start_date:start,end_date:end,timezone:'America/New_York',geographic_scope:'NYC geographic pickups, excluding special TLC zones 264 and 265'}
  return {period,kpi:{total_pickups:hourly.reduce((a,b)=>a+b.pickups,0),geographic_zones:zone_demand.length,peak_demand_hour:peak.pickups?peak:null,model_r2:forecast.r2,model_r2_scope:'GBT held-out Test',period},hourly_demand:hourly,zone_demand,top_zones:zone_demand.slice(0,10).map((row,i)=>({...row,rank:i+1})),borough_demand:[...boroughs].map(([borough,pickups])=>({borough,pickups,zones:zone_demand.filter(row=>row.borough===borough).length})),forecast}
}
function response(url) {
  const p = url.pathname, q = url.searchParams
  if (p.endsWith('/ai-forecast/protocol')) return { ...protocol, available_models:['jan_apr_LR'], selected_model:'jan_apr_LR', source:'data/processed/step8e_v1/protocol_frozen.json' }
  if (p.endsWith('/ai-forecast/models')) return { rows: metrics.rows.map(row => ({ ...row, selected_on_validation:row.name==='jan_apr_LR', baseline:row.name.startsWith('lag') })) }
  if (p.endsWith('/ai-forecast/analysis')) return forecastAnalysis(url)
  if (p.endsWith('/ai-forecast/hour-zones')) { const hour = q.get('time'); const rows=forecastRows.filter(row=>date(row.pickup_hour)===hour); return {time:hour,zones:groups(rows,row=>Number(row.PULocationID),q.get('policy')||'raw','zone_id')} }
  if (p.endsWith('/graph/summary')) return { source:{source_export:'saved GraphX export',source_analysis:'saved GraphX analysis'},statistics:graphSummary }
  if (p.endsWith('/graph/vertices')) return {items:vertices,total:vertices.length}
  if (p.endsWith('/graph/pagerank')) return {items:[...vertices].sort((a,b)=>b.pagerank-a.pagerank).slice(0,10)}
  if (p.endsWith('/graph/corridors')) return {items:edges.slice(0,20).map((e,i)=>({rank:i+1,src:e.src,dst:e.dst,src_zone:e.src_name,dst_zone:e.dst_name,trip_count:e.trip_count}))}
  if (p.endsWith('/graph/components')) return {count:graphSummary.weak_component_count,items:graphSummary.weak_components,isolated_vertex_ids:graphSummary.isolated_vertex_ids}
  if (p.endsWith('/graph/edges')) { const filtered=edges.filter(e=>!q.has('zone_id') || (q.get('direction')==='in'?e.dst:e.src)===Number(q.get('zone_id'))),items=filtered.slice(0,Number(q.get('top_n')||20));return {items,visible_connections:items.length,available_connections:filtered.length,visible_trips:items.reduce((n,e)=>n+e.trip_count,0)} }
  if (p.endsWith('/demand/analytics')) return demandAnalysis(url)
  if (p.endsWith('/overview')) return overviewAnalysis(url)
  return null
}

const browser = await chromium.launch({ channel:'msedge', headless:true, args:['--use-angle=swiftshader','--enable-webgl','--disable-web-security'] })
const page = await browser.newPage({viewport:{width:1600,height:1000},deviceScaleFactor:1})
page.on('console', message => { if (message.type()==='error') console.log('BROWSER:',message.text()) })
await page.route('http://127.0.0.1:8000/**', async route => { const body=response(new URL(route.request().url())); await route.fulfill({status:body?200:404,contentType:'application/json',body:JSON.stringify(body??{detail:'Unavailable'})}) })
if (process.env.ONLY_TOOLTIPS) {
  const tooltipOutput=resolve('../artifacts/step9C2');mkdirSync(tooltipOutput,{recursive:true})
  async function findTooltip(match, mode) {
    const map=page.locator('[data-map-ready]').first(),box=await map.boundingBox()
    const points=mode==='network'?[[.72,.72],[.6,.58],[.55,.5],[.5,.45],[.75,.6]]: [[.5,.48],[.55,.55],[.45,.6],[.6,.45],[.35,.65]]
    for(let y=.2;y<.86;y+=.035)for(let x=.12;x<.9;x+=.035)points.push([x,y])
    for(const [x,y] of points){await page.mouse.move(box.x+box.width*x,box.y+box.height*y);await page.waitForTimeout(28);const popup=page.locator('.smart-map-popup').first();if(await popup.count() && (await popup.textContent())?.includes(match))return {popup,box}}
    throw Error(`No ${match} tooltip found in ${mode}`)
  }
  async function check(name,hash,match,mode){
    await page.goto('http://127.0.0.1:5180/'+hash,{waitUntil:'domcontentloaded'});await page.locator('[data-map-ready="true"]').first().waitFor({timeout:30000});await page.waitForTimeout(1200)
    for(const view of ['3d','2d']){
      if(view==='2d'){await page.getByRole('button',{name:'Switch to 2D'}).click();await page.waitForTimeout(600)}
      const {popup,box}=await findTooltip(match,mode)
      const colors=await popup.evaluate(el=>{const style=selector=>getComputedStyle(el.querySelector(selector));const tip=style('.maplibregl-popup-tip');return {background:style('.maplibregl-popup-content').backgroundColor,title:style('.smart-map-tooltip__title').color,secondary:style('.smart-map-tooltip__secondary').color,value:style('.smart-map-tooltip__metric strong').color,tip:[tip.borderTopColor,tip.borderBottomColor,tip.borderLeftColor,tip.borderRightColor],rect:el.getBoundingClientRect().toJSON()}})
      if(colors.background!=='rgb(17, 28, 46)'||colors.title!=='rgb(241, 245, 249)'||colors.secondary!=='rgb(148, 163, 184)'||colors.value!=='rgb(45, 212, 191)'||!colors.tip.includes('rgb(17, 28, 46)'))throw Error(`${name} ${view} palette mismatch: ${JSON.stringify(colors)}`)
      if(colors.rect.left<box.x-2||colors.rect.right>box.x+box.width+2||colors.rect.top<box.y-2||colors.rect.bottom>box.y+box.height+2){await page.locator('[data-map-ready]').first().screenshot({path:resolve(tooltipOutput,`${name}_${view}_overflow.png`)});throw Error(`${name} ${view} popup outside map: ${JSON.stringify({box,rect:colors.rect})}`)}
      await page.locator('[data-map-ready]').first().screenshot({path:resolve(tooltipOutput,`${name}_${view}_tooltip.png`)});console.log(name,view,(await popup.textContent()).slice(0,120),colors.background,colors.value)
    }
  }
  if (!process.env.ONLY_NETWORK_TOOLTIP) {
    await check('overview','#/','Observed demand','zone')
    await check('demand','#/demand','Observed demand','zone')
    await check('forecast','#/forecasting','Predicted demand','zone')
  }
  await check('network','#/network','Trip volume','network')
  await Promise.race([browser.close(), new Promise(resolve => setTimeout(resolve, 5000))]);process.exit(0)
}
async function capture(name, hash, prep) { await page.goto('http://127.0.0.1:5180/'+hash); await page.waitForTimeout(3500); if(prep) await prep(); await page.waitForTimeout(1500); const map=page.locator('[data-map-ready]').first(); await map.screenshot({path:resolve(output,name+'.png')}); console.log(name,await map.getAttribute('data-map-ready'),await map.getAttribute('data-map-mode')) }
if (process.env.ONLY_FALLBACK) { await page.goto('http://127.0.0.1:5180/?fallback2d#/forecasting',{waitUntil:'domcontentloaded'}); await page.locator('svg[aria-label="2D TLC zone fallback map"]').waitFor({timeout:30000}); await page.locator('[data-map-mode]').first().screenshot({path:resolve(output,'fallback_2d.png')}); await browser.close();process.exit(0) }
if (process.env.ONLY_COLUMN) { await page.goto('http://127.0.0.1:5180/#/forecasting',{waitUntil:'domcontentloaded'}); await page.locator('[data-map-ready="true"]').waitFor({timeout:30000}); await page.getByLabel('Map geometry').selectOption('columns'); await page.waitForTimeout(2500); await page.locator('[data-map-ready]').first().screenshot({path:resolve(output,'forecast_columns_3d.png')}); await browser.close();process.exit(0) }
await capture('forecast_predicted_3d','#/forecasting')
await capture('forecast_error_3d','#/forecasting',async()=>page.getByLabel('Map metric').selectOption('rmse'))
await capture('forecast_zone_series','#/forecasting',async()=>{await page.getByLabel('TLC zone').selectOption('161');await page.waitForTimeout(1800);await page.screenshot({path:resolve(output,'forecast_zone_series_full.png'),fullPage:true})})
if (process.env.ONLY_FORECAST) { await browser.close(); process.exit(0) }
await capture('network_arcs_3d','#/network')
await capture('demand_3d','#/demand',async()=>{await page.getByLabel('Period',{exact:true}).selectOption('2026-07');await page.waitForTimeout(1500)})
await page.setViewportSize({width:390,height:844});await capture('mobile_forecast','#/forecasting')
await page.goto('http://127.0.0.1:5180/?fallback2d#/forecasting',{waitUntil:'domcontentloaded'});await page.locator('svg[aria-label="2D TLC zone fallback map"]').waitFor({timeout:30000});await page.locator('[data-map-mode]').first().screenshot({path:resolve(output,'fallback_2d.png')})
await browser.close()
process.exit(0)
