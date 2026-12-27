from collections import Counter
from datetime import date, datetime
from math import isclose

import pyarrow.dataset as ds
from fastapi.testclient import TestClient

from app.core.config import HOURLY_DATASET
from app.main import app
from app.services.parquet_service import demand_rows

client = TestClient(app)


def test_health_and_source_grid():
    response = client.get('/api/health')
    assert response.status_code == 200
    assert response.json()['status'] == 'ok'
    rows = demand_rows()
    assert len(rows) == 263 * 744 == 195_672
    assert len({(row.location_id, row.date_ordinal, row.hour) for row in rows}) == len(rows)
    assert len({row.location_id for row in rows}) == 263
    assert len({(row.date_ordinal, row.hour) for row in rows}) == 744
    assert sum(row.pickups for row in rows) == 4_359_650


def test_calendar_fields_at_october_boundaries():
    dataset = ds.dataset(HOURLY_DATASET, format='parquet')
    for day, hour, expected_timestamp in (
        (date(2026, 10, 1), 0, datetime(2026, 9, 30, 23)),
        (date(2026, 10, 31), 23, datetime(2026, 10, 31, 22)),
    ):
        table = dataset.to_table(columns=['pickup_date', 'hour', 'pickup_hour'],
                                 filter=(ds.field('pickup_date') == day) & (ds.field('hour') == hour))
        assert table.num_rows == 263
        assert table['pickup_hour'][0].as_py() == expected_timestamp


def test_overview_consistency_and_documented_points():
    data = client.get('/api/overview').json()
    assert data['kpi']['total_pickups'] == 4_359_650
    assert data['kpi']['geographic_zones'] == 263
    assert data['kpi']['peak_demand_hour'] == {'hour': 18, 'pickups': 307_005}
    assert len(data['hourly_demand']) == 24
    assert sum(item['pickups'] for item in data['hourly_demand']) == 4_359_650
    assert sum(item['pickups'] for item in data['zone_demand']) == 4_359_650
    assert sum(item['pickups'] for item in data['borough_demand']) == 4_359_650
    assert data['top_zones'][0]['location_id'] == 237
    assert data['top_zones'][0]['pickups'] == 203_040
    assert data['period']['timezone'] == 'America/New_York'


def test_filter_consistency_and_validation():
    params = {'borough': 'Queens', 'start_date': '2026-10-10', 'end_date': '2026-10-12'}
    data = client.get('/api/overview', params=params).json()
    total = data['kpi']['total_pickups']
    assert total > 0
    assert total == sum(item['pickups'] for item in data['zone_demand'])
    assert total == sum(item['pickups'] for item in data['hourly_demand'])
    assert all(item['borough'] == 'Queens' for item in data['zone_demand'])
    zone = client.get('/api/overview', params={**params, 'zone_id': 132}).json()
    assert zone['kpi']['total_pickups'] == sum(item['pickups'] for item in zone['zone_demand'])
    assert zone['kpi']['geographic_zones'] == 1
    assert client.get('/api/overview', params={'start_date': '2026-11-01'}).status_code == 422
    assert client.get('/api/overview', params={'start_date': '2026-10-20', 'end_date': '2026-10-10'}).status_code == 422
    assert client.get('/api/overview', params={'hour': 24}).status_code == 422
    assert client.get('/api/overview', params={'borough': 'Atlantis'}).status_code == 422
    hour = client.get('/api/overview', params={'hour': 18}).json()
    assert hour['kpi']['total_pickups'] == 307_005
    assert hour['period']['hour'] == 18


def test_zone_zero_and_missing_are_distinct():
    references = client.get('/api/zones').json()
    assert len(references) == 265
    assert sum(item['has_demand_grid'] for item in references) == 263
    data = client.get('/api/demand/by-zone').json()['items']
    assert Counter(item['status'] for item in data)['zero'] == 5
    zero_id = next(item['location_id'] for item in data if item['status'] == 'zero')
    assert client.get(f'/api/zones/{zero_id}').json()['status'] == 'zero'
    assert client.get('/api/overview', params={'zone_id': zero_id}).json()['kpi']['peak_demand_hour'] is None
    missing = client.get('/api/zones/264').json()
    assert missing['status'] == 'missing' and missing['pickups'] is None
    assert client.get('/api/zones/999').status_code == 422


def test_saved_forecast_metrics_and_local_calendar():
    test = client.get('/api/forecasts/metrics', params={'split': 'test'}).json()
    val = client.get('/api/forecasts/metrics', params={'split': 'val'}).json()
    assert test['count'] == 22_881 and val['count'] == 22_618
    assert isclose(test['mae'], 4.859, abs_tol=0.001)
    assert isclose(test['rmse'], 13.704, abs_tol=0.001)
    assert isclose(test['r2'], 0.9593, abs_tol=0.0001)
    assert test['start_local_hour'] == '2026-10-28T09:00:00'
    assert test['end_local_hour'] == '2026-10-31T23:00:00'
    series = client.get('/api/forecasts/series', params={'split': 'test'}).json()['items']
    assert series[0]['local_hour'] == test['start_local_hour']
    assert series[-1]['local_hour'] == test['end_local_hour']
    assert client.get('/api/forecasts/metrics', params={'split': 'train'}).status_code == 422


def test_cors_only_local_vite():
    allowed = client.get('/api/health', headers={'Origin': 'http://127.0.0.1:5173'})
    denied = client.get('/api/health', headers={'Origin': 'https://example.com'})
    assert allowed.headers['access-control-allow-origin'] == 'http://127.0.0.1:5173'
    assert 'access-control-allow-origin' not in denied.headers
