import assert from 'node:assert/strict'
import test from 'node:test'
import { analysisQuery } from '../src/services/forecastService.ts'

test('forecast query keeps model, split, policy and geographic/date filters', () => {
  const query = new URLSearchParams(analysisQuery({ model: 'jan_apr_LR', split: 'test', policy: 'clipped', zoneId: 132,
    borough: 'Queens', startDate: '2026-07-20', endDate: '2026-07-21', granularity: 'hour' }))
  assert.equal(query.get('model'), 'jan_apr_LR')
  assert.equal(query.get('split'), 'test')
  assert.equal(query.get('policy'), 'clipped')
  assert.equal(query.get('zone_id'), '132')
  assert.equal(query.get('borough'), 'Queens')
  assert.equal(query.get('start_date'), '2026-07-20')
  assert.equal(query.get('granularity'), 'hour')
})

test('unfiltered query omits optional filters', () => {
  const query = new URLSearchParams(analysisQuery({ model: 'april_RF', split: 'validation', policy: 'raw', zoneId: null,
    borough: '', startDate: '', endDate: '', granularity: 'day' }))
  for (const field of ['zone_id', 'borough', 'start_date', 'end_date']) assert.equal(query.has(field), false)
})
