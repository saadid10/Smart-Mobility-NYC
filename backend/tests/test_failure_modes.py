"""Controlled API failure checks without touching validated artifacts."""

from fastapi.testclient import TestClient
from pyarrow import ArrowInvalid

from app.api import routes
from app.main import app


client = TestClient(app)


def test_missing_processed_export_returns_503(monkeypatch):
    def unavailable(*_args):
        raise FileNotFoundError('temporary missing fixture')

    monkeypatch.setattr(routes, 'seasonal_analytics', unavailable)
    response = client.get('/api/demand/analytics', params={'month': '2026-01'})
    assert response.status_code == 503
    assert response.json() == {'detail': 'Required processed dataset is unavailable'}


def test_invalid_processed_export_returns_503(monkeypatch):
    def invalid(*_args):
        raise ValueError('invalid saved export')

    monkeypatch.setattr(routes, 'seasonal_analytics', invalid)
    response = client.get('/api/demand/analytics', params={'month': '2026-01'})
    assert response.status_code == 503
    assert 'invalid saved export' in response.json()['detail']


def test_unreadable_parquet_returns_503(monkeypatch):
    def invalid(*_args):
        raise ArrowInvalid('simulated corrupt Parquet')

    monkeypatch.setattr(routes, 'seasonal_analytics', invalid)
    response = client.get('/api/demand/analytics', params={'month': '2026-01'})
    assert response.status_code == 503
    assert response.json() == {'detail': 'Required processed dataset is invalid or unreadable'}
