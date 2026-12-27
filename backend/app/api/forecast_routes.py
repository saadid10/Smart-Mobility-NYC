"""Historical 8D/8E MLlib result consultation; no Spark runtime."""

from datetime import date
from typing import Literal

from fastapi import APIRouter, HTTPException, Query

from app.services.forecast_service import MODELS, analyze, global_metrics, hour_zones, metadata, source

router = APIRouter(prefix='/ai-forecast', tags=['AI Forecasting — historical July 2026'])


@router.get('/protocol')
def protocol():
    _, frozen, api, _ = metadata()
    return {'source': 'data/processed/step8e_v1/protocol_frozen.json',
            'selected_model': frozen['selected_model'], 'selection_rule': frozen['selection_rule'],
            'periods': frozen['periods'], 'expected_rows': frozen['expected_rows'],
            'model_inputs': frozen['model_inputs'], 'pipelines': frozen['pipelines'],
            'rolling_protocol': 'Historical rolling one-step-ahead, using earlier observed demand; not autonomous future forecasting.',
            'prediction_fields': {'raw': api['raw_field'], 'clipped': api['prediction_field']},
            'test_used_for_selection': False, 'available_models': MODELS,
            'limits': ['Four discontinuous 2026 months', 'Annual generalization is unproven',
                       'October historical evaluation is a different period']}


@router.get('/models')
def models():
    return global_metrics()


def _result(model: str, split: str, policy: str, zone_id: int | None, borough: str | None,
            start_date: date | None, end_date: date | None, granularity: str):
    if model not in MODELS:
        raise HTTPException(422, 'Only six exported model prediction series support filtering; baselines have aggregate metrics only')
    if start_date and end_date and start_date > end_date:
        raise HTTPException(422, 'start_date must be on or before end_date')
    return analyze(model, split, policy, zone_id, borough,
                   start_date.isoformat() if start_date else None,
                   end_date.isoformat() if end_date else None, granularity)


@router.get('/analysis')
def analysis(model: str = 'jan_apr_LR', split: Literal['train', 'validation', 'test'] = 'test',
             policy: Literal['raw', 'clipped'] = 'raw', zone_id: int | None = Query(None, ge=1, le=263),
             borough: str | None = None, start_date: date | None = None, end_date: date | None = None,
             granularity: Literal['hour', 'day'] = 'day'):
    """Exact filtered metrics and bounded daily/hourly series from Parquet predictions."""
    result = _result(model, split, policy, zone_id, borough, start_date, end_date, granularity)
    # 31 days × 24 hours at most for a single exported period; train may have 47 days.
    return result


@router.get('/summary')
def summary():
    rows = global_metrics()['rows']
    return {'source': source(), 'selected_model': 'jan_apr_LR',
            'test': next(row for row in rows if row['name'] == 'jan_apr_LR' and row['split'] == 'test'),
            'validation': next(row for row in rows if row['name'] == 'jan_apr_LR' and row['split'] == 'validation'),
            'horizon': 'rolling one-step-ahead (1 hour)', 'test_period': '2026-07-20 to 2026-07-31'}


@router.get('/hour-zones')
def forecast_hour_zones(time: str, model: str = 'jan_apr_LR',
                        split: Literal['train', 'validation', 'test'] = 'test',
                        policy: Literal['raw', 'clipped'] = 'raw', borough: str | None = None):
    if model not in MODELS:
        raise HTTPException(422, 'Unknown exported model')
    try:
        from datetime import datetime
        stamp = datetime.fromisoformat(time)
        if stamp.tzinfo is not None or stamp.minute or stamp.second or stamp.microsecond:
            raise ValueError('Expected a New York local whole hour without timezone')
    except ValueError as exc:
        raise HTTPException(422, str(exc)) from exc
    result = hour_zones(model, split, policy, stamp.isoformat(timespec='minutes'), borough)
    if not result['zones']:
        raise HTTPException(404, 'No saved predictions for this hour')
    return result
