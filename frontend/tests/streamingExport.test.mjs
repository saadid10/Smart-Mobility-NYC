import test from 'node:test'
import assert from 'node:assert/strict'
import { readFileSync } from 'node:fs'
import { resolve } from 'node:path'

const base=resolve('../data/streaming_replay/monitor_exports/step7D_20261215T143653Z_938c2ad4')
const read=name=>JSON.parse(readFileSync(resolve(base,name),'utf8'))
const monitor=read('monitor.json'),frames=read('frames.json').frames,audit=read('audit.json')

test('24 distinct chronological, committed historical hours',()=>{
  assert.deepEqual(monitor.batches.map(row=>row.batch_id),Array.from({length:24},(_,i)=>i))
  assert.deepEqual(monitor.batches.map(row=>row.historical_hour),Array.from({length:24},(_,i)=>i))
  assert.deepEqual(frames.map(row=>row.batch_id),Array.from({length:24},(_,i)=>i))
  assert.equal(audit.commits,24)
  assert.equal(audit.offsets,24)
})

test('saved frames conserve events, special zones and geographic pickups',()=>{
  monitor.batches.forEach((batch,index)=>{
    const frame=frames[index],previous=frames[index-1]
    assert.equal(batch.events,batch.eligible+batch.excluded)
    assert.equal(frame.cumulative_events,batch.cumulative_events)
    assert.equal(frame.cumulative_events,frame.cumulative_eligible+frame.cumulative_excluded)
    assert.equal(frame.cumulative_events,(previous?.cumulative_events??0)+batch.events)
    assert.equal(frame.cumulative_eligible,(previous?.cumulative_eligible??0)+batch.eligible)
    const zoneSum=frame.zone_hour_counts.reduce((sum,row)=>sum+row.pickup_count,0)
    const hourSum=frame.zone_hour_counts.filter(row=>row.hour===batch.historical_hour).reduce((sum,row)=>sum+row.pickup_count,0)
    assert.equal(zoneSum,batch.cumulative_eligible)
    assert.equal(hourSum,batch.eligible)
  })
  assert.equal(frames.at(-1).cumulative_events,145831)
  assert.equal(frames.at(-1).cumulative_eligible,145634)
  assert.equal(frames.at(-1).cumulative_excluded,197)
})

test('restart boundary and independent batch comparison are exactly recorded',()=>{
  assert.equal(audit.controlled_stop_after_batch,11)
  assert.equal(audit.resume_first_batch,12)
  assert.equal(monitor.batches[11].cumulative_events,42350)
  assert.equal(monitor.batches[12].cumulative_events,48484)
  assert.equal(audit.detailed_cells,3332)
  assert.equal(monitor.comparison.status,'identical')
  assert.equal(monitor.comparison.different_cells,0)
  assert.equal(audit.source_batch_stream_cell_equality,true)
  assert.equal(monitor.animation.active_spark_query,false)
})
