import assert from 'node:assert/strict'
import test from 'node:test'
import { destinationFeatures, flowFeatures, flowLine } from '../src/lib/networkGeometry.ts'

const edge = { src: 237, dst: 236, src_lon: -73.96, src_lat: 40.77,
  dst_lon: -73.95, dst_lat: 40.78, src_name: 'A', dst_name: 'B', trip_count: 29766,
  is_self_loop: false }

test('directed arcs preserve endpoints and trip volumes', () => {
  const coordinates = flowLine(edge)
  assert.deepEqual(coordinates[0], [-73.96, 40.77])
  assert.deepEqual(coordinates[2], [-73.95, 40.78])
  assert.notDeepEqual(coordinates[1], [-73.955, 40.775])
  const feature = flowFeatures([edge]).features[0]
  assert.equal(feature.properties.trip_count, 29766)
  assert.equal(feature.properties.src, 237)
  assert.equal(feature.properties.dst, 236)
  assert.deepEqual(destinationFeatures([edge]).features[0].geometry.coordinates, [-73.95, 40.78])
})

test('loops are excluded from interzone lines', () => {
  const loop = { ...edge, dst: 237, is_self_loop: true }
  assert.equal(flowFeatures([edge, loop]).features.length, 1)
  assert.equal(destinationFeatures([edge, loop]).features.length, 1)
  assert.throws(() => flowLine(loop), /Self-loop/)
})
