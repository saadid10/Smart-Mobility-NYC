/** Visual tooltip spot check with real API and local TLC geometries. */
import {chromium} from 'playwright'
import {mkdirSync,writeFileSync} from 'node:fs'
import {resolve} from 'node:path'

const out=resolve('../artifacts/step10A/final')
mkdirSync(out,{recursive:true})
const browser=await chromium.launch({channel:'msedge',headless:true,args:['--use-angle=swiftshader','--enable-webgl']})
const page=await browser.newPage({viewport:{width:1600,height:1000}})
await page.route('http://127.0.0.1:8000/**',async route=>{
  const response=await route.fetch({url:route.request().url().replace(':8000/',':8001/')})
  await route.fulfill({response})
})
const results=[]
for(const [name,hash] of [['overview','#/overview'],['demand','#/demand'],['network','#/network'],['forecast','#/forecasting'],['streaming','#/streaming']]){
  await page.goto('http://127.0.0.1:5173/'+hash)
  await page.locator('[data-map-ready="true"]').first().waitFor({timeout:45000})
  const section=page.locator('[data-map-ready="true"]').first()
  await section.scrollIntoViewIfNeeded()
  const box=await section.boundingBox()
  if(!box){results.push({name,error:'map outside viewport'});continue}
  for(const mode of ['3d','2d']){
    let found=false, style=null, inside=null
    for(const fy of [.32,.42,.52,.62,.72,.82]){
      if(found)break
      for(const fx of [.25,.35,.45,.55,.65,.75]){
        await page.mouse.move(box.x+box.width*fx,box.y+box.height*fy)
        await page.waitForTimeout(35)
        const popup=page.locator('.smart-map-popup .maplibregl-popup-content').first()
        if(await popup.isVisible().catch(()=>false)){
          const p=await popup.boundingBox()
          style=await popup.evaluate(el=>({background:getComputedStyle(el).backgroundColor,color:getComputedStyle(el).color,border:getComputedStyle(el).borderColor}))
          inside=Boolean(p&&p.x>=box.x-2&&p.y>=box.y-2&&p.x+p.width<=box.x+box.width+2&&p.y+p.height<=box.y+box.height+2)
          await page.screenshot({path:resolve(out,`${name}_tooltip_${mode}.png`)})
          found=true
          break
        }
      }
    }
    results.push({name,mode,found,style,inside_map:inside})
    if(mode==='3d')await page.getByRole('button',{name:'Switch to 2D'}).first().click()
  }
}
writeFileSync(resolve(out,'tooltip_audit.json'),JSON.stringify(results,null,2))
console.log(JSON.stringify(results))
await Promise.race([browser.close(),new Promise(resolve=>setTimeout(resolve,5000))])
process.exit(0)
