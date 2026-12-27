import hashlib
import json

from fastapi.testclient import TestClient

from app.core.config import SEASONAL_HOURLY_DATASET, SEASONAL_MANIFEST
from app.main import app

client = TestClient(app)
EXPECTED = {'2026-01': (195_672, 3_718_951), '2026-04': (189_360, 3_825_196),
            '2026-07': (195_672, 3_523_862), '2026-10': (195_672, 4_359_650)}


def test_source_parts_match_validated_manifest():
    manifest = json.loads(SEASONAL_MANIFEST.read_text(encoding='utf-8'))
    for month, entry in manifest['months'].items():
        assert (entry['grid_metrics']['rows'], entry['grid_metrics']['pickups']) == EXPECTED[month]
        for part in entry['grid_output']['parts']:
            path = SEASONAL_HOURLY_DATASET / 'year=2026' / f'month={int(month[-2:])}' / part['name']
            assert path.stat().st_size == part['bytes']
            assert hashlib.sha256(path.read_bytes()).hexdigest() == part['sha256']


def test_four_month_totals_and_visual_conservation():
    response = client.get('/api/demand/analytics')
    assert response.status_code == 200
    data = response.json()
    assert data['kpi']['total_pickups'] == 15_427_659
    assert data['kpi']['zone_hours'] == 776_376
    assert data['kpi']['geographic_zones'] == 263
    assert data['kpi']['observed_days'] == 123
    assert data['scope']['months'] == list(EXPECTED)
    assert data['source']['manifest'].endswith('step8c_manifest_v1.json')
    for month in data['months']:
        assert month['pickups'] == EXPECTED[month['month']][1]
    for field in ('daily', 'hourly', 'months', 'zone_demand', 'borough_demand'):
        assert sum(item['pickups'] for item in data[field]) == data['kpi']['total_pickups']
    assert sum(item['pickups'] for item in data['map']) == data['kpi']['total_pickups']


def test_months_filters_and_missing_versus_zero():
    for month, (rows, pickups) in EXPECTED.items():
        data = client.get('/api/demand/analytics', params={'month': month}).json()
        assert (data['kpi']['zone_hours'], data['kpi']['total_pickups']) == (rows, pickups)
        assert len(data['months']) == 1
    zero = client.get('/api/demand/analytics', params={'month': '2026-07', 'zone_id': 1,
                                                        'start_date': '2026-07-01', 'end_date': '2026-07-01'}).json()
    assert zero['kpi']['zone_hours'] == 24
    assert sum(item['pickups'] for item in zero['daily']) == zero['kpi']['total_pickups']
    observed = client.get('/api/demand/analytics', params={'month': '2026-01', 'start_date': '2026-01-01',
                                                           'end_date': '2026-01-01', 'hour': 0}).json()
    assert observed['kpi']['zone_hours'] == 263
    assert observed['kpi']['zero_demand_zone_hours'] > 0
    assert sum(item['status'] == 'zero' for item in observed['map']) == observed['kpi']['zero_demand_zone_hours']
    missing = client.get('/api/demand/analytics', params={'start_date': '2026-02-01',
                                                           'end_date': '2026-02-03'}).json()
    assert missing['kpi']['zone_hours'] == 0 and missing['daily'] == []
    assert client.get('/api/demand/analytics', params={'month': '2026-02'}).status_code == 422
    assert client.get('/api/demand/analytics', params={'zone_id': 264}).status_code == 422
    assert client.get('/api/demand/analytics', params={'hour': 24}).status_code == 422


def test_filtered_kpi_chart_map_agreement():
    data = client.get('/api/demand/analytics', params={'month': '2026-04', 'borough': 'Queens',
                                                        'start_date': '2026-04-10', 'end_date': '2026-04-11',
                                                        'hour': 18}).json()
    assert data['kpi']['zone_hours'] > 0
    assert data['kpi']['total_pickups'] == sum(item['pickups'] for item in data['daily'])
    assert data['kpi']['total_pickups'] == sum(item['pickups'] for item in data['map'])
    assert data['kpi']['total_pickups'] == sum(item['pickups'] for item in data['hourly'])
    assert all(item['borough'] == 'Queens' for item in data['zone_demand'])
    assert len(data['hourly']) == 1 and data['hourly'][0]['hour'] == 18
    assert all(item['pickups'] is None for item in data['heatmap'] if item['hour'] != 18)
