import assert from 'node:assert/strict'
import test from 'node:test'
import { seasonalQuery, asMapDemand } from '../src/services/seasonalDemandService.ts'

test('query includes only selected real periods and active filters', () => {
  const query = new URLSearchParams(seasonalQuery({ month: '2026-07', borough: 'Queens', hour: 0,
    startDate: '2026-07-20', endDate: '2026-07-21' }))
  assert.equal(query.get('month'), '2026-07')
  assert.equal(query.get('hour'), '0')
  assert.equal(query.get('borough'), 'Queens')
  assert.equal(query.get('start_date'), '2026-07-20')
  assert.equal(query.get('end_date'), '2026-07-21')
  assert.equal(query.has('zone_id'), false)
})

test('map mapping preserves measured zero separately from absent zones', () => {
  const mapped = asMapDemand({ zone_demand: [
    { location_id: 1, name: 'Newark Airport', borough: 'EWR', pickups: 0, status: 'zero' },
    { location_id: 2, name: 'Jamaica Bay', borough: 'Queens', pickups: 5, status: 'available' },
  ] })
  assert.equal(mapped.length, 2)
  assert.equal(mapped[0].status, 'zero')
  assert.equal(mapped[0].pickups, 0)
  assert.equal(mapped[1].pickups, 5)
})
