import assert from 'node:assert/strict'
import { writeFileSync } from 'node:fs'

const port = process.env.CDP_PORT || '9224'
const targets = await fetch(`http://127.0.0.1:${port}/json`).then(response => response.json())
const target = targets.find(item => item.type === 'page')
if (!target) throw new Error('No Edge page target')
const socket = new WebSocket(target.webSocketDebuggerUrl)
const pending = new Map()
let sequence = 0
socket.onmessage = event => {
  const message = JSON.parse(event.data)
  if (message.id) { pending.get(message.id)?.(message); pending.delete(message.id); return }
  if (message.method === 'Runtime.exceptionThrown') console.log('JS_EXCEPTION', message.params?.exceptionDetails?.text)
  if (message.method === 'Network.loadingFailed') console.log('NETWORK_FAIL', message.params?.errorText)
  if (message.method === 'Network.responseReceived' && /geojson|openfreemap|worker/.test(message.params?.response?.url ?? '')) console.log('NETWORK', message.params.response.status, message.params.response.url)
}
await new Promise((resolve, reject) => { socket.onopen = resolve; socket.onerror = reject })
function send(method, params = {}) { const id = ++sequence; return new Promise(resolve => { pending.set(id, resolve); socket.send(JSON.stringify({ id, method, params })) }) }
for (const method of ['Runtime.enable', 'Network.enable', 'Page.enable']) await send(method)
await send('Network.setBlockedURLs', { urls: process.env.BLOCK_TILES === '1' ? ['*tiles.openfreemap.org*'] : [] })
const mobile = process.env.MOBILE === '1'
await send('Emulation.setDeviceMetricsOverride', { width: mobile ? 390 : 1440, height: mobile ? 950 : 2200, deviceScaleFactor: 1, mobile })
await send('Page.navigate', { url: `http://127.0.0.1:5173/?networktest=${Date.now()}#/network` })
await new Promise(resolve => setTimeout(resolve, 16000))
async function inspect(label) {
  const reply = await send('Runtime.evaluate', { expression: `({ready:document.querySelector('[aria-label="October 2026 origin destination map"]')?.dataset.mapReady,zones:document.querySelector('[aria-label="October 2026 origin destination map"]')?.dataset.zoneCount,flows:document.querySelector('[aria-label="October 2026 origin destination map"]')?.dataset.visibleFlows,october:document.body.innerText.toLowerCase().includes('october 2026 only'),vertices:document.body.innerText.includes('37,135'),trips:document.body.innerText.includes('4,337,309'),fallback:document.body.innerText.includes('External tiles unavailable'),isolated:document.body.innerText.includes('Isolated vertex: no interzone connections'),zone:document.querySelector('select[aria-label="TLC graph zone"]')?.value,direction:document.querySelector('select[aria-label="Flow direction"]')?.value,top:document.querySelector('select[aria-label="Top connections"]')?.value})`, returnByValue: true })
  const value = reply.result?.result?.value
  console.log(label, JSON.stringify(value))
  return value
}
const initial = await inspect('INITIAL')
assert.equal(initial.ready, 'true'); assert.equal(initial.zones, '263'); assert.equal(initial.flows, '20')
assert.equal(initial.october, true); assert.equal(initial.vertices, true); assert.equal(initial.trips, true)
if (process.env.BLOCK_TILES === '1') assert.equal(initial.fallback, true)
const shot = await send('Page.captureScreenshot', { format: 'png', captureBeyondViewport: false })
if (shot.result?.data) writeFileSync(mobile ? 'artifacts/step9b_network_mobile.png' : process.env.BLOCK_TILES === '1' ? 'artifacts/step9b_network_fallback.png' : 'artifacts/step9b_network_desktop.png', Buffer.from(shot.result.data, 'base64'))
if (mobile) { const layout=await send('Runtime.evaluate',{expression:`({viewport:innerWidth,scroll:document.documentElement.scrollWidth})`,returnByValue:true});console.log('MOBILE_LAYOUT',JSON.stringify(layout.result?.result?.value));assert.ok(layout.result.result.value.scroll<=layout.result.result.value.viewport+1) }
if (process.env.BLOCK_TILES === '1' || mobile) { socket.close(); process.exit(0) }
await send('Runtime.evaluate', { expression: `(()=>{const el=document.querySelector('select[aria-label="TLC graph zone"]');el.value='132';el.dispatchEvent(new Event('change',{bubbles:true}))})()` })
await new Promise(resolve => setTimeout(resolve, 2500))
await send('Runtime.evaluate', { expression: `(()=>{const el=document.querySelector('select[aria-label="Flow direction"]');el.value='in';el.dispatchEvent(new Event('change',{bubbles:true}))})()` })
await send('Runtime.evaluate', { expression: `(()=>{const el=document.querySelector('select[aria-label="Top connections"]');el.value='10';el.dispatchEvent(new Event('change',{bubbles:true}))})()` })
await new Promise(resolve => setTimeout(resolve, 3500))
const selected = await inspect('JFK_IN_TOP10')
assert.equal(selected.ready, 'true'); assert.equal(selected.zone, '132'); assert.equal(selected.direction, 'in'); assert.equal(selected.top, '10'); assert.equal(selected.flows, '10')
await send('Runtime.evaluate', { expression: `(()=>{const el=document.querySelector('select[aria-label="TLC graph zone"]');el.value='103';el.dispatchEvent(new Event('change',{bubbles:true}))})()` })
await new Promise(resolve => setTimeout(resolve, 3000))
const isolated = await inspect('ISOLATED_103')
assert.equal(isolated.ready, 'true'); assert.equal(isolated.zone, '103'); assert.equal(isolated.flows, '0'); assert.equal(isolated.isolated, true)
await send('Page.navigate', {url:`http://127.0.0.1:5173/?overviewcheck=${Date.now()}#/overview`})
await new Promise(resolve=>setTimeout(resolve,6500))
const overview=await send('Runtime.evaluate',{expression:`({heading:document.body.innerText.includes('Urban Mobility Overview'),october:document.body.innerText.includes('4,359,650')})`,returnByValue:true})
console.log('OVERVIEW',JSON.stringify(overview.result?.result?.value))
assert.equal(overview.result?.result?.value?.heading,true);assert.equal(overview.result?.result?.value?.october,true)
await send('Page.navigate', {url:`http://127.0.0.1:5173/?demandcheck=${Date.now()}#/demand`})
await new Promise(resolve=>setTimeout(resolve,15000))
const demand=await send('Runtime.evaluate',{expression:`({heading:document.body.innerText.includes('Demand Analytics'),pickups:document.body.innerText.includes('15,427,659'),map:document.querySelector('[aria-label="New York TLC taxi zone map"]')?.dataset.mapReady})`,returnByValue:true})
console.log('DEMAND',JSON.stringify(demand.result?.result?.value))
assert.equal(demand.result?.result?.value?.heading,true);assert.equal(demand.result?.result?.value?.pickups,true);assert.equal(demand.result?.result?.value?.map,'true')
socket.close()
