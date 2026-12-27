import test from 'node:test'
import assert from 'node:assert/strict'
import { streamingMapDemand } from '../src/lib/streamingMapState.ts'

test('initial replay has unavailable zone counts, while completed hours have verified zeros', () => {
  const names = new Map([[1, {name:'Newark Airport', borough:'EWR'}]])
  const initial = streamingMapDemand(-1, [], names)
  assert.equal(initial.length, 263)
  assert.equal(initial[0].status, 'missing')
  const first = streamingMapDemand(0, [{zone_id:2,pickup_count:7}], names)
  assert.equal(first[0].status, 'zero')
  assert.equal(first[0].pickups, 0)
  assert.equal(first[1].status, 'available')
  assert.equal(first[1].pickups, 7)
})
