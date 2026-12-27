import assert from 'node:assert/strict'
import test from 'node:test'
import { graphEdgesQuery } from '../src/services/graphService.ts'

test('global network query limits visible edges', () => {
  const query = new URLSearchParams(graphEdgesQuery(null, 'out', 20))
  assert.equal(query.get('top_n'), '20')
  assert.equal(query.has('zone_id'), false)
  assert.equal(query.has('direction'), false)
})

test('selected zone query keeps direction and top N', () => {
  const query = new URLSearchParams(graphEdgesQuery(132, 'in', 50))
  assert.equal(query.get('zone_id'), '132')
  assert.equal(query.get('direction'), 'in')
  assert.equal(query.get('top_n'), '50')
})
