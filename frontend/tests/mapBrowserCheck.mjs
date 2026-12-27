import { writeFileSync } from 'node:fs'
import assert from 'node:assert/strict'
const targets = await fetch(`http://127.0.0.1:${process.env.CDP_PORT || '9223'}/json`).then(r => r.json())
const target = targets.find(item => item.type === 'page')
if (!target) throw new Error('No browser page target')
const socket = new WebSocket(target.webSocketDebuggerUrl)
const pending = new Map()
let sequence = 0
socket.onmessage = event => {
  const message = JSON.parse(event.data)
  if (message.id) { pending.get(message.id)?.(message); pending.delete(message.id); return }
  const method = message.method
  const params = message.params ?? {}
  if (method === 'Runtime.consoleAPICalled' && ['error', 'warning'].includes(params.type)) console.log('CONSOLE', params.type, params.args?.map(arg => arg.value ?? arg.description).join(' '))
  if (method === 'Runtime.exceptionThrown') console.log('EXCEPTION', params.exceptionDetails?.text, params.exceptionDetails?.exception?.description)
  if (method === 'Log.entryAdded') console.log('LOG', params.entry?.level, params.entry?.text)
  if (method === 'Network.loadingFailed') console.log('NETWORK_FAIL', params.errorText, params.blockedReason ?? '')
  if (method === 'Network.responseReceived' && /geojson|openfreemap|worker/.test(params.response?.url ?? '')) console.log('NETWORK_RESPONSE', params.response.status, params.response.url)
}
await new Promise((resolve, reject) => { socket.onopen = resolve; socket.onerror = reject })
function send(method, params = {}) { const id = ++sequence; return new Promise(resolve => { pending.set(id, resolve); socket.send(JSON.stringify({ id, method, params })) }) }
for (const method of ['Runtime.enable', 'Log.enable', 'Network.enable', 'Page.enable']) await send(method)
await send('Network.setBlockedURLs', {urls:process.env.BLOCK_TILES === '1' ? ['*tiles.openfreemap.org*'] : process.env.BLOCK_GEO === '1' ? ['*taxi_zones_4326.geojson*'] : []})
await send('Emulation.setDeviceMetricsOverride', {width: 1440, height: 2200, deviceScaleFactor: 1, mobile: false})
await send('Page.navigate', { url: `http://127.0.0.1:5173/?maptest=${Date.now()}#/demand` })
await new Promise(resolve => setTimeout(resolve, 23000))
const inspect = async label => {const state = await send('Runtime.evaluate', { expression: `({loading:document.body.innerText.includes('Loading map and TLC zones'),error:document.body.innerText.includes('Local TLC GeoJSON could not be loaded'),mapReady:document.querySelector('[aria-label="New York TLC taxi zone map"]')?.dataset.mapReady,zones:document.querySelector('[aria-label="New York TLC taxi zone map"]')?.dataset.zoneCount,max:document.querySelector('[aria-label="New York TLC taxi zone map"]')?.dataset.maxPickups,size:(()=>{let r=document.querySelector('[aria-label="New York TLC taxi zone map"]')?.getBoundingClientRect();return [r?.width,r?.height]})(),month:document.querySelector('select[aria-label="Period"]')?.value,borough:document.querySelector('select[aria-label="Borough"]')?.value,selected:document.querySelector('input[aria-label="TLC zone ID"]')?.value,janTotal:document.body.innerText.includes('3,718,951'),octTotal:document.body.innerText.includes('4,359,650')})`, returnByValue: true });const value=state.result?.result?.value;console.log(label,JSON.stringify(value));return value}
const initial=await inspect('INITIAL')
assert.equal(initial.loading,false)
if(process.env.BLOCK_GEO==='1')assert.equal(initial.error,true)
else {assert.equal(initial.mapReady,'true');assert.equal(initial.zones,'263');assert.ok(initial.size[0]>0&&initial.size[1]>0);assert.equal(initial.max,'686874')}
const image = await send('Page.captureScreenshot', {format:'png',captureBeyondViewport:false})
if(image.result?.data) writeFileSync(process.env.BLOCK_TILES === '1' ? 'artifacts/step9a1_map_local_fallback.png' : process.env.BLOCK_GEO === '1' ? 'artifacts/step9a1_map_geo_error.png' : 'artifacts/step9a1_map_fixed.png',Buffer.from(image.result.data,'base64'))
if (process.env.BLOCK_TILES === '1' || process.env.BLOCK_GEO === '1') {socket.close();process.exit(0)}
await send('Runtime.evaluate',{expression:`(()=>{const el=document.querySelector('select[aria-label="Period"]');el.value='2026-01';el.dispatchEvent(new Event('change',{bubbles:true}))})()`})
await new Promise(resolve=>setTimeout(resolve,5000))
const january=await inspect('JANUARY')
assert.equal(january.mapReady,'true');assert.equal(january.janTotal,true);assert.equal(january.max,'160343')
await send('Runtime.evaluate',{expression:`(()=>{const el=document.querySelector('select[aria-label="Borough"]');el.value='Queens';el.dispatchEvent(new Event('change',{bubbles:true}))})()`})
await new Promise(resolve=>setTimeout(resolve,4000))
const queens=await inspect('QUEENS')
assert.equal(queens.mapReady,'true');assert.equal(queens.borough,'Queens');assert.equal(queens.max,'152586')
await send('Runtime.evaluate',{expression:`(()=>{const el=document.querySelector('input[aria-label="TLC zone ID"]');Object.getOwnPropertyDescriptor(HTMLInputElement.prototype,'value').set.call(el,'132');el.dispatchEvent(new Event('input',{bubbles:true}))})()`})
await new Promise(resolve=>setTimeout(resolve,4000))
const zone=await inspect('ZONE_132')
assert.equal(zone.mapReady,'true');assert.equal(zone.selected,'132');assert.equal(zone.max,'152586')
socket.close()
