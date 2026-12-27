/** Controlled Edge checks against the real FastAPI API; saved only under step10A. */
import {chromium} from 'playwright'
import {mkdirSync, writeFileSync} from 'node:fs'
import {resolve} from 'node:path'

const out=resolve('../artifacts/step10A/final')
mkdirSync(out,{recursive:true})
const browser=await chromium.launch({channel:'msedge',headless:true,args:['--use-angle=swiftshader','--enable-webgl']})
const page=await browser.newPage({viewport:{width:1440,height:900}})
const findings={}
const errors=[]
page.on('pageerror',e=>errors.push(e.message))
await page.route('http://127.0.0.1:8000/**',async route=>{
  const response=await route.fetch({url:route.request().url().replace(':8000/',':8001/')})
  await route.fulfill({response})
})
await page.goto('http://127.0.0.1:5173/#/demand')
await page.locator('[data-map-ready="true"]').first().waitFor({timeout:45000})
await page.getByRole('button',{name:'Fullscreen map'}).first().click()
findings.fullscreen_entered=await page.evaluate(()=>Boolean(document.fullscreenElement))
await page.keyboard.press('Escape')
await page.waitForFunction(()=>!document.fullscreenElement,null,{timeout:3000}).catch(()=>{})
findings.escape_exited_fullscreen=await page.evaluate(()=>!document.fullscreenElement)
if(!findings.escape_exited_fullscreen)await page.evaluate(()=>document.exitFullscreen())
findings.fullscreen_exited=await page.evaluate(()=>!document.fullscreenElement)
await page.goto('http://127.0.0.1:5173/?fallback2d#/demand')
await page.getByRole('img',{name:'2D TLC zone fallback map'}).waitFor({timeout:45000})
findings.fallback_2d=true
await page.screenshot({path:resolve(out,'demand_fallback_2d.png')})

const errorPage=await browser.newPage({viewport:{width:1200,height:800}})
await errorPage.route('http://127.0.0.1:8000/api/streaming/**',route=>route.abort('failed'))
await errorPage.goto('http://127.0.0.1:5173/#/streaming')
await errorPage.getByText(/Unable to load|Failed to fetch|error|retry/i).first().waitFor({timeout:20000})
findings.streaming_error_visible=true
await errorPage.screenshot({path:resolve(out,'streaming_error_state.png')})
findings.page_errors=errors
writeFileSync(resolve(out,'interaction_audit.json'),JSON.stringify(findings,null,2))
console.log(JSON.stringify(findings))
await Promise.race([browser.close(),new Promise(resolve=>setTimeout(resolve,5000))])
process.exit(!findings.fullscreen_entered||!findings.fullscreen_exited||!findings.fallback_2d||errors.length?1:0)
