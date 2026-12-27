/** Edge browser check against the immutable step 7D JSON exports when FastAPI is unavailable. */
import { chromium } from 'playwright'
import { readFileSync, mkdirSync } from 'node:fs'
import { resolve } from 'node:path'
import assert from 'node:assert/strict'

const root = resolve('..')
const exportDir = resolve(root, 'data/streaming_replay/monitor_exports/step7D_20261215T143653Z_938c2ad4')
const read = name => JSON.parse(readFileSync(resolve(exportDir, name), 'utf8'))
const monitor = read('monitor.json'), frames = read('frames.json').frames, audit = read('audit.json')
const realApi = Boolean(process.env.REAL_API)
const artifacts = resolve(root, realApi ? 'artifacts/step9D/real_api' : 'artifacts/step9D')
mkdirSync(artifacts, { recursive: true })
assert.equal(monitor.batches.length, 24)
assert.deepEqual(monitor.batches.map(row => row.batch_id), Array.from({length:24},(_,i)=>i))
assert.equal(monitor.batches.at(-1).cumulative_events, 145831)

function zoneTotals(id, scope) {
  const totals = new Map()
  for (const row of frames[id].zone_hour_counts) {
    if (scope === 'batch' && row.hour !== monitor.batches[id].historical_hour) continue
    totals.set(row.zone_id, (totals.get(row.zone_id) ?? 0) + row.pickup_count)
  }
  return [...totals].map(([zone_id,pickup_count])=>({zone_id,pickup_count}))
}
function mock(url) {
  const path = url.pathname.replace('/api/streaming','')
  if (path === '/summary') return {source:'data/streaming_replay/monitor_exports/step7D_20261215T143653Z_938c2ad4',dataset_kind:monitor.dataset_kind,simulation_notice:monitor.simulation_notice,historical_period:monitor.historical_period,run_status:monitor.run_status,kpis:monitor.kpis,animation:monitor.animation,commits:audit.commits,detailed_cells:audit.detailed_cells}
  if (path === '/batches') return {items:monitor.batches.map(row=>({...row,commit_state:'committed'})),total:24}
  if (path === '/recovery') return {checkpoint:monitor.checkpoint,controlled_stop_after_batch:audit.controlled_stop_after_batch,resume_first_batch:audit.resume_first_batch,commits:audit.commits,offsets:audit.offsets,scope:'Local controlled stop and checkpoint restart'}
  if (path === '/consistency') return {comparison:monitor.comparison,audit,scope:'Local historical replay'}
  if (path === '/zones') {const id=Number(url.searchParams.get('batch_id')),scope=url.searchParams.get('scope');return {batch_id:id,scope,items:zoneTotals(id,scope)}}
  const series = path.match(/^\/zones\/(\d+)\/series$/)
  if (series) {const zone_id=Number(series[1]);return {zone_id,items:monitor.batches.map(batch=>({batch_id:batch.batch_id,historical_hour:batch.historical_hour,pickup_count:zoneTotals(batch.batch_id,'batch').find(row=>row.zone_id===zone_id)?.pickup_count??0,cumulative_pickups:zoneTotals(batch.batch_id,'cumulative').find(row=>row.zone_id===zone_id)?.pickup_count??0}))}}
  return null
}

const browser = await chromium.launch({channel:'msedge',headless:true,args:['--use-angle=swiftshader','--enable-webgl']})
const page = await browser.newPage({viewport:{width:1600,height:1000},deviceScaleFactor:1})
page.on('console',message=>{if(message.type()==='error')console.log('BROWSER:',message.text())})
await page.route('http://127.0.0.1:8000/**',async route=>{
  if (realApi) { const response=await route.fetch({url:route.request().url().replace(':8000/',':8001/')});await route.fulfill({response});return }
  const body=mock(new URL(route.request().url()))
  await route.fulfill({status:body?200:404,contentType:'application/json',body:JSON.stringify(body??{detail:'Unavailable'})})
})
await page.goto('http://127.0.0.1:5173/#/streaming',{waitUntil:'domcontentloaded'})
await page.getByRole('heading',{name:'Streaming Monitor'}).waitFor()
await page.locator('[data-map-ready="true"]').waitFor({timeout:30000})
const kpi = label => page.locator('article').filter({hasText:label}).first()
const waitEvents = value => page.waitForFunction(expected => [...document.querySelectorAll('article')].find(el=>el.textContent?.includes('PROCESSED EVENTS'))?.textContent?.includes(expected),value)
assert.match(await kpi('PROCESSED EVENTS').textContent(),/0/)
assert.match(await page.locator('main aside').first().textContent(),/Current batch pickups—/)
assert.match(await page.getByLabel('Micro-batch chart legend').textContent(),/Events received.*Eligible geographic pickups/)
await page.screenshot({path:resolve(artifacts,'initial.png'),fullPage:false})
await page.getByRole('button',{name:'Next batch'}).click()
await page.waitForFunction(()=>document.querySelector('[data-max-pickups]')?.getAttribute('data-max-pickups')!=='0')
assert.match(await kpi('PROCESSED EVENTS').textContent(),/3,313/)
assert.equal(await page.locator('[data-map-mode]').first().getAttribute('data-map-mode'),'3d')
await page.screenshot({path:resolve(artifacts,'dynamic_3d.png'),fullPage:false})
await page.getByRole('button',{name:'Switch to 2D'}).click()
assert.equal(await page.locator('[data-map-mode]').first().getAttribute('data-map-mode'),'2d')
await page.getByRole('button',{name:'Switch to 3D'}).click()
await page.getByRole('button',{name:'Previous batch'}).click()
assert.match(await kpi('PROCESSED EVENTS').textContent(),/0/)
await page.getByRole('button',{name:'Play replay'}).click()
await page.waitForTimeout(1500)
assert.match(await page.getByText('Replay Running').first().textContent(),/Replay Running/)
await page.screenshot({path:resolve(artifacts,'running.png'),fullPage:false})
await page.getByLabel('Replay speed').selectOption('2')
await page.waitForTimeout(700)
await page.getByRole('button',{name:'Pause replay'}).click()
const paused=await kpi('PROCESSED EVENTS').textContent()
assert(monitor.batches.some(batch=>paused?.includes(batch.cumulative_events.toLocaleString('en-US'))))
await page.waitForTimeout(1400)
assert.equal(await kpi('PROCESSED EVENTS').textContent(),paused)
await page.getByLabel('Replay speed').selectOption('4')
await page.getByRole('button',{name:'Select batch 11'}).click()
await waitEvents('42,350')
assert.match(await kpi('PROCESSED EVENTS').textContent(),/42,350/)
await page.getByLabel('Map volume scope').selectOption('cumulative')
await page.waitForFunction(()=>document.querySelector('select[aria-label="Map volume scope"]')?.value==='cumulative')
assert.equal(await page.getByLabel('Map volume scope').inputValue(),'cumulative')
await page.screenshot({path:resolve(artifacts,'checkpoint_boundary.png'),fullPage:false})
await page.getByRole('heading',{name:'Checkpoint & Recovery'}).locator('..').screenshot({path:resolve(artifacts,'checkpoint_panel.png')})
await page.getByRole('button',{name:'Next batch'}).click()
await waitEvents('48,484')
assert.match(await kpi('PROCESSED EVENTS').textContent(),/48,484/)
await page.getByRole('button',{name:'Select batch 23'}).click()
await waitEvents('145,831')
assert.match(await kpi('PROCESSED EVENTS').textContent(),/145,831/)
assert.match(await kpi('ELIGIBLE PICKUPS').textContent(),/145,634/)
assert.match(await kpi('SPECIAL ZONES').textContent(),/197/)
await page.getByRole('heading',{name:'Batch vs Streaming · full validated day (1 Oct 2026)'}).waitFor()
await page.screenshot({path:resolve(artifacts,'final.png'),fullPage:false})
await page.screenshot({path:resolve(artifacts,'final_full.png'),fullPage:true})
await page.locator('main aside').first().locator('button').first().click()
assert.match(await page.locator('main aside').first().textContent(),/TLC #/)
await page.getByRole('button',{name:'Reset replay'}).click()
assert.match(await kpi('PROCESSED EVENTS').textContent(),/0/)
await page.setViewportSize({width:390,height:844})
await page.screenshot({path:resolve(artifacts,'mobile.png'),fullPage:false})
await page.locator('[data-map-ready]').first().scrollIntoViewIfNeeded()
await page.screenshot({path:resolve(artifacts,'mobile_map.png'),fullPage:false})
await Promise.race([browser.close(),new Promise(resolve=>setTimeout(resolve,5000))])
console.log('Edge streaming replay check passed; screenshots:',artifacts)
process.exit(0)
