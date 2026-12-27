from fastapi.testclient import TestClient

from app.main import app
from app.services.forecast_service import _acc, _add, _finish

client = TestClient(app)


def test_raw_and_clipped_match_validated_test():
    raw = client.get('/api/ai-forecast/analysis').json()
    clipped = client.get('/api/ai-forecast/analysis', params={'policy': 'clipped'}).json()
    assert raw['source']['artifact'].endswith('/jan_apr_LR/test')
    assert raw['metrics']['n'] == clipped['metrics']['n'] == 75744
    assert abs(raw['metrics']['mae'] - 3.88011896128) < 1e-8
    assert abs(raw['metrics']['rmse'] - 10.095710786566) < 1e-8
    assert abs(raw['metrics']['r2'] - .962580154683) < 1e-9
    assert abs(clipped['metrics']['mae'] - 3.762316314412) < 1e-8
    assert abs(clipped['metrics']['rmse'] - 10.082429664014) < 1e-8
    assert raw['metrics']['negative_count'] == clipped['metrics']['negative_count'] == 12565
    assert sum(row['n'] for row in raw['zones']) == 75744
    assert sum(row['n'] for row in raw['series']) == 75744
    assert len(raw['zones']) == 263


def test_filtered_metrics_recomputed_from_exact_rows():
    response = client.get('/api/ai-forecast/analysis', params={
        'zone_id': 132, 'borough': 'Queens', 'start_date': '2026-07-20', 'end_date': '2026-07-20',
        'granularity': 'hour'})
    assert response.status_code == 200
    body = response.json()
    assert body['metrics']['n'] == 24
    assert len(body['series']) == 24
    assert sum(row['n'] for row in body['series']) == 24
    assert sum(row['actual_total'] for row in body['series']) == body['metrics']['actual_total']
    assert client.get('/api/ai-forecast/analysis', params={'start_date': '2026-07-22', 'end_date': '2026-07-20'}).status_code == 422
    empty = client.get('/api/ai-forecast/analysis', params={'start_date': '2026-10-01'}).json()
    assert empty['metrics']['n'] == 0 and empty['metrics']['r2'] is None


def test_protocol_and_global_comparisons_are_frozen():
    protocol = client.get('/api/ai-forecast/protocol').json()
    assert protocol['selected_model'] == 'jan_apr_LR'
    assert protocol['test_used_for_selection'] is False
    assert protocol['expected_rows']['test'] == 75744
    rows = client.get('/api/ai-forecast/models').json()['rows']
    assert len([row for row in rows if row['split'] == 'test']) == 8
    assert len([row for row in rows if row['split'] == 'validation']) == 8
    assert abs(next(row for row in rows if row['name'] == 'lag168' and row['split'] == 'test')['rmse'] - 11.951649596332) < 1e-10
    assert client.get('/api/ai-forecast/analysis', params={'model': 'lag168'}).status_code == 422


def test_metrics_use_global_sst_and_clipping_preserves_raw_negative_count():
    rows = [dict(label=0, prediction=-2, prediction_clipped=0),
            dict(label=10, prediction=8, prediction_clipped=8)]
    raw, clipped = _acc(), _acc()
    for row in rows:
        _add(raw, row, 'raw')
        _add(clipped, row, 'clipped')
    assert _finish(raw)['r2'] == .84
    assert abs(_finish(clipped)['r2'] - .92) < 1e-12
    assert _finish(clipped)['negative_count'] == 1


def test_hour_replay_uses_only_saved_prediction_rows():
    hour = client.get('/api/ai-forecast/hour-zones', params={'time': '2026-07-20T00:00'}).json()
    assert hour['model'] == 'jan_apr_LR'
    assert hour['split'] == 'test'
    assert sum(row['n'] for row in hour['zones']) == 263
    assert sum(row['actual_total'] for row in hour['zones']) >= 0
    assert client.get('/api/ai-forecast/hour-zones', params={'time': '2026-08-01T00:00'}).status_code == 404
    assert client.get('/api/ai-forecast/hour-zones', params={'time': '2026-07-20T00:30'}).status_code == 422
