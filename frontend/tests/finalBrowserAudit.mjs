/** Five-page Edge audit with requests forwarded to the real local FastAPI server on port 8001. */
import { chromium } from 'playwright'
import { mkdirSync, writeFileSync } from 'node:fs'
import { resolve } from 'node:path'

const phase = process.env.AUDIT_PHASE || 'baseline'
const out = resolve('../artifacts/step10A', phase)
mkdirSync(out, {recursive:true})
const browser = await chromium.launch({channel:'msedge',headless:true,args:['--use-angle=swiftshader','--enable-webgl']})
const page = await browser.newPage({viewport:{width:1600,height:1000},deviceScaleFactor:1})
const problems = [], rows = []
page.on('pageerror',error=>problems.push({type:'pageerror',message:error.message}))
page.on('console',message=>{if(message.type()==='error')problems.push({type:'console',message:message.text()})})
await page.route('http://127.0.0.1:8000/**',async route=>{
  const response = await route.fetch({url:route.request().url().replace(':8000/',':8001/')})
  await route.fulfill({response})
})
for (const [name,hash] of [['overview','#/overview'],['demand','#/demand'],['network','#/network'],['forecast','#/forecasting'],['streaming','#/streaming']]) {
  const started = Date.now(), before = problems.length
  await page.goto('http://127.0.0.1:5173/'+hash,{waitUntil:'domcontentloaded'})
  await page.locator('[data-map-ready="true"]').first().waitFor({timeout:45000})
  await page.waitForTimeout(900)
  const map=page.locator('[data-map-ready]').first()
  const mode=await map.getAttribute('data-map-mode')
  await page.screenshot({path:resolve(out,`${name}_desktop.png`),fullPage:false})
  await page.getByRole('button',{name:'Switch to 2D'}).first().click()
  await page.waitForTimeout(450)
  const mode2d=await map.getAttribute('data-map-mode')
  await page.getByRole('button',{name:'Switch to 3D'}).first().click()
  rows.push({name,ready_ms:Date.now()-started,initial_mode:mode,after_toggle:mode2d,errors:problems.slice(before)})
}
await page.setViewportSize({width:390,height:844})
await page.goto('http://127.0.0.1:5173/#/streaming',{waitUntil:'domcontentloaded'})
await page.locator('[data-map-ready="true"]').first().waitFor({timeout:45000})
await page.screenshot({path:resolve(out,'streaming_mobile.png'),fullPage:false})
await page.locator('[data-map-ready]').first().scrollIntoViewIfNeeded()
await page.screenshot({path:resolve(out,'streaming_mobile_map.png'),fullPage:false})
writeFileSync(resolve(out,'browser_audit.json'),JSON.stringify({phase,rows,problems},null,2))
await Promise.race([browser.close(),new Promise(resolve=>setTimeout(resolve,5000))])
console.log(JSON.stringify({phase,rows,problem_count:problems.length}))
process.exit(0)
