import assert from 'node:assert/strict'
import { writeFileSync } from 'node:fs'

const port = process.env.CDP_PORT || '9225'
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
  if (message.method === 'Network.responseReceived' && /geojson|openfreemap|ai-forecast/.test(message.params?.response?.url ?? '')) console.log('NETWORK', message.params.response.status, message.params.response.url)
}
await new Promise((resolve, reject) => { socket.onopen = resolve; socket.onerror = reject })
function send(method, params = {}) { const id = ++sequence; return new Promise(resolve => { pending.set(id, resolve); socket.send(JSON.stringify({ id, method, params })) }) }
for (const method of ['Runtime.enable', 'Network.enable', 'Page.enable']) await send(method)
await send('Network.setBlockedURLs', { urls: process.env.BLOCK_TILES === '1' ? ['*tiles.openfreemap.org*'] : [] })
const mobile = process.env.MOBILE === '1'
await send('Emulation.setDeviceMetricsOverride', { width: mobile ? 390 : 1440, height: mobile ? 900 : 2200, deviceScaleFactor: 1, mobile })
await send('Page.navigate', { url: `http://127.0.0.1:5173/?forecasttest=${Date.now()}#/forecasting` })
await new Promise(resolve => setTimeout(resolve, 14000))
async function inspect(label) {
  const reply = await send('Runtime.evaluate', { expression: `({heading:document.body.innerText.includes('AI Forecasting'),selected:document.body.innerText.includes('jan_apr_LR'),rows:document.body.innerText.includes('75,744'),rmse:document.body.innerText.includes('10.0957'),mapReady:document.querySelector('[aria-label="TLC forecast error map"]')?.dataset.mapReady,zones:document.querySelector('[aria-label="TLC forecast error map"]')?.dataset.zoneCount,policy:document.querySelector('select[aria-label="Prediction policy"]')?.value,scope:document.body.innerText.includes('rolling one-step-ahead'),error:document.querySelector('[role="alert"]')?.innerText,scroll:document.documentElement.scrollWidth,viewport:innerWidth})`, returnByValue: true })
  const value = reply.result?.result?.value
  console.log(label, JSON.stringify(value))
  return value
}
const initial = await inspect('INITIAL')
assert.equal(initial.heading, true); assert.equal(initial.selected, true); assert.equal(initial.rows, true)
assert.equal(initial.mapReady, 'true'); assert.equal(initial.zones, '263'); assert.equal(initial.scope, true)
if (mobile) assert.ok(initial.scroll <= initial.viewport + 1)
const shot = await send('Page.captureScreenshot', { format: 'png', captureBeyondViewport: false })
if (shot.result?.data) writeFileSync(mobile ? 'artifacts/step9c_forecast_mobile.png' : process.env.BLOCK_TILES === '1' ? 'artifacts/step9c_forecast_fallback.png' : 'artifacts/step9c_forecast_desktop.png', Buffer.from(shot.result.data, 'base64'))
if (!mobile && process.env.BLOCK_TILES !== '1') {
  await send('Runtime.evaluate', { expression: `(()=>{const el=document.querySelector('select[aria-label="Prediction policy"]');el.value='clipped';el.dispatchEvent(new Event('change',{bubbles:true}))})()` })
  await new Promise(resolve => setTimeout(resolve, 2500))
  const clipped = await inspect('CLIPPED')
  assert.equal(clipped.policy, 'clipped'); assert.equal(clipped.rows, true)
  await send('Runtime.evaluate', { expression: `(()=>{const el=document.querySelector('select[aria-label="Borough"]');el.value='Queens';el.dispatchEvent(new Event('change',{bubbles:true}))})()` })
  await new Promise(resolve => setTimeout(resolve, 2500))
  const borough = await inspect('QUEENS')
  assert.equal(borough.mapReady, 'true')
  for (const [route, text] of [['overview', 'Urban Mobility Overview'], ['demand', 'Demand Analytics'], ['network', 'Mobility Network']]) {
    await send('Page.navigate', { url: `http://127.0.0.1:5173/?regression=${Date.now()}#/${route}` })
    await new Promise(resolve => setTimeout(resolve, route === 'overview' ? 4500 : 9000))
    const reply = await send('Runtime.evaluate', { expression: `({heading:document.body.innerText.includes(${JSON.stringify(text)}),error:document.querySelector('[role="alert"]')?.innerText})`, returnByValue: true })
    console.log('REGRESSION', route, JSON.stringify(reply.result?.result?.value))
    assert.equal(reply.result?.result?.value?.heading, true)
  }
}
socket.close()
