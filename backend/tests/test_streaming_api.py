"""Step 7D saved export contract; no Spark runtime or raw trip scan."""

from fastapi.testclient import TestClient

from app.main import app

client = TestClient(app)


def test_historical_summary_and_conservation():
    summary = client.get('/api/streaming/summary').json()
    assert summary['animation']['active_spark_query'] is False
    assert summary['kpis']['events'] == 145831
    assert summary['kpis']['eligible_pickups'] == 145634
    assert summary['kpis']['excluded_special_events'] == 197
    assert summary['kpis']['micro_batches'] == summary['commits'] == 24
    assert summary['detailed_cells'] == 3332


def test_24_ordered_batches_and_exact_cumulative_counters():
    rows = client.get('/api/streaming/batches').json()['items']
    assert [row['batch_id'] for row in rows] == list(range(24))
    assert [row['historical_hour'] for row in rows] == list(range(24))
    assert all(row['committed_utc'] for row in rows)
    assert all(row['commit_state'] == 'committed' for row in rows)
    for index, row in enumerate(rows):
        previous = rows[index - 1] if index else None
        assert row['events'] == row['eligible'] + row['excluded']
        assert row['cumulative_events'] == row['cumulative_eligible'] + row['cumulative_excluded']
        assert row['cumulative_events'] == (previous['cumulative_events'] if previous else 0) + row['events']
        assert row['cumulative_eligible'] == (previous['cumulative_eligible'] if previous else 0) + row['eligible']
    assert rows[11]['cumulative_events'] == 42350
    assert rows[23]['cumulative_events'] == 145831
    assert client.get('/api/streaming/batches/24').status_code == 404


def test_each_saved_map_frame_matches_its_batch_and_cumulative_total():
    rows = client.get('/api/streaming/batches').json()['items']
    for row in rows:
        batch_id = row['batch_id']
        current = client.get('/api/streaming/zones', params={'batch_id': batch_id, 'scope': 'batch'}).json()
        cumulative = client.get('/api/streaming/zones', params={'batch_id': batch_id, 'scope': 'cumulative'}).json()
        assert sum(item['pickup_count'] for item in current['items']) == row['eligible']
        assert sum(item['pickup_count'] for item in cumulative['items']) == row['cumulative_eligible']
        assert all(1 <= item['zone_id'] <= 263 for item in current['items'])
    assert client.get('/api/streaming/zones', params={'batch_id': 24}).status_code == 422
    assert client.get('/api/streaming/zones', params={'batch_id': 0, 'scope': 'future'}).status_code == 422


def test_checkpoint_boundary_and_independent_comparison():
    recovery = client.get('/api/streaming/recovery').json()
    timeline = client.get('/api/streaming/timeline').json()
    consistency = client.get('/api/streaming/consistency').json()
    assert recovery['controlled_stop_after_batch'] == timeline['controlled_stop_after_batch'] == 11
    assert recovery['resume_first_batch'] == timeline['resume_first_batch'] == 12
    assert recovery['commits'] == recovery['offsets'] == 24
    assert recovery['checkpoint']['failure_recovery_tested'] is False
    assert consistency['comparison']['status'] == 'identical'
    assert consistency['comparison']['different_cells'] == 0
    assert consistency['comparison']['detailed_cells'] == 3332
    assert consistency['audit']['events'] == 145831
    assert consistency['audit']['eligible'] == 145634
    assert consistency['audit']['excluded'] == 197
    assert consistency['audit']['source_batch_stream_cell_equality'] is True
    assert len(timeline['items']) == 24


def test_selected_zone_series_is_recorded_and_bounded():
    series = client.get('/api/streaming/zones/237/series').json()['items']
    assert len(series) == 24
    assert sum(item['pickup_count'] for item in series) == series[-1]['cumulative_pickups'] == 7341
    assert client.get('/api/streaming/zones/264/series').status_code == 404
