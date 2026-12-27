import assert from 'node:assert/strict'
import test from 'node:test'
import { geographicTlcFeatures, withAbortTimeout, zoneMapState } from '../src/lib/mapAssets.ts'

test('network deadline aborts a stalled external style request', async () => {
  let aborted = false
  await assert.rejects(withAbortTimeout(signal => new Promise(() => {
    signal.addEventListener('abort', () => { aborted = true })
  }), 10), /timed out/)
  assert.equal(aborted, true)
})

test('local TLC map accepts 263 geometries and ignores two special zones', () => {
  const features = Array.from({ length: 265 }, (_, index) => ({
    properties: { LocationID: index + 1 }, geometry: index < 263 ? { type: 'Polygon', coordinates: [] } : null,
  }))
  assert.equal(geographicTlcFeatures({ type: 'FeatureCollection', features }).length, 263)
  assert.throws(() => geographicTlcFeatures({ type: 'FeatureCollection', features: features.slice(1) }), /Expected 263/)
})

test('choropleth state preserves real totals, zero and filtered geography', () => {
  const feature = { properties: { LocationID: 132, Borough: 'Queens' } }
  assert.deepEqual(zoneMapState(feature, { pickups: 605362, status: 'available' }, null),
    { pickups: 605362, status: 'available' })
  assert.deepEqual(zoneMapState(feature, { pickups: 0, status: 'zero' }, null),
    { pickups: 0, status: 'zero' })
  assert.deepEqual(zoneMapState(feature, undefined, null), { pickups: 0, status: 'missing' })
  assert.deepEqual(zoneMapState(feature, { pickups: 605362, status: 'available' }, null, 'Manhattan'),
    { pickups: 605362, status: 'outside' })
  assert.deepEqual(zoneMapState(feature, { pickups: 605362, status: 'available' }, 237),
    { pickups: 605362, status: 'outside' })
})
