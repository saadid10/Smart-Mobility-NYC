"""Read-only access to the frozen 8D/8E prediction exports."""

import json
import math
from collections import defaultdict
from datetime import date, datetime
from functools import lru_cache

import pyarrow.dataset as ds

from app.core.config import PROCESSED

ROOT = PROCESSED / 'step8e_v1'
MODELS = ('april_LR', 'april_RF', 'april_GBT', 'jan_apr_LR', 'jan_apr_RF', 'jan_apr_GBT')
SPLITS = ('train', 'validation', 'test')
POLICIES = ('raw', 'clipped')


@lru_cache(maxsize=1)
def metadata():
    return (json.loads((ROOT / 'metrics.json').read_text(encoding='utf-8-sig')),
            json.loads((ROOT / 'protocol_frozen.json').read_text(encoding='utf-8-sig')),
            json.loads((ROOT / 'api_summary.json').read_text(encoding='utf-8-sig')),
            json.loads((PROCESSED / 'step8d_colab_v1' / 'baselines_validation.json').read_text(encoding='utf-8-sig')))


def source(model='jan_apr_LR', split='test'):
    return {'artifact': f'data/processed/step8e_v1/predictions/{model}/{split}',
            'protocol': 'rolling_one_step_ahead', 'timezone': 'America/New_York',
            'scope': metadata()[1]['periods'][('train_jan_apr' if model.startswith('jan_') else 'train_april') if split == 'train' else split]}


def global_metrics():
    metrics, protocol, api, _baselines = metadata()
    rows = []
    for row in metrics['rows']:
        item = dict(row)
        item['selected_on_validation'] = row['name'] == protocol['selected_model']
        item['baseline'] = row['name'] in ('lag24', 'lag168')
        rows.append(item)
    return {'source': {'metrics': 'data/processed/step8e_v1/metrics.json'},
            'selected_model': protocol['selected_model'], 'rows': rows, 'api_summary': api}


def _filtered_rows(model, split, zone_id, borough, start_date, end_date):
    path = ROOT / 'predictions' / model / split
    if not path.exists():
        raise FileNotFoundError(path)
    dataset = ds.dataset(str(path), format='parquet')
    predicate = None
    for expression in ((ds.field('PULocationID') == zone_id) if zone_id is not None else None,
                       (ds.field('Borough') == borough) if borough else None,
                       (ds.field('pickup_date') >= date.fromisoformat(start_date)) if start_date else None,
                       (ds.field('pickup_date') <= date.fromisoformat(end_date)) if end_date else None):
        if expression is not None:
            predicate = expression if predicate is None else predicate & expression
    cols = ['PULocationID', 'Borough', 'pickup_hour', 'pickup_date', 'hour', 'label', 'prediction', 'prediction_clipped']
    for batch in dataset.scanner(columns=cols, filter=predicate, batch_size=8192).to_batches():
        yield from batch.to_pylist()


def _acc():
    return {'n': 0, 'sum_y': 0., 'sum_y2': 0., 'sum_actual': 0., 'sum_predicted': 0.,
            'sum_abs': 0., 'sum_sq': 0., 'sum_error': 0., 'negative_count': 0, 'under_count': 0}


def _add(acc, row, policy):
    y = float(row['label'])
    p = float(row['prediction' if policy == 'raw' else 'prediction_clipped'])
    error = p - y
    acc['n'] += 1
    acc['sum_y'] += y
    acc['sum_y2'] += y*y
    acc['sum_actual'] += y
    acc['sum_predicted'] += p
    acc['sum_abs'] += abs(error)
    acc['sum_sq'] += error*error
    acc['sum_error'] += error
    acc['negative_count'] += row['prediction'] < 0
    acc['under_count'] += error < 0


def _finish(acc):
    n = acc['n']
    if not n:
        return {'n': 0, 'mae': None, 'rmse': None, 'r2': None, 'bias': None,
                'negative_count': 0, 'negative_fraction': None, 'under_count': 0}
    sst = acc['sum_y2'] - acc['sum_y']**2/n
    return {'n': n, 'mae': acc['sum_abs']/n, 'rmse': math.sqrt(acc['sum_sq']/n),
            'r2': 1-acc['sum_sq']/sst if sst > 0 else None,
            'bias': acc['sum_error']/n, 'negative_count': acc['negative_count'],
            'negative_fraction': acc['negative_count']/n, 'under_count': acc['under_count'],
            'actual_total': acc['sum_actual'], 'predicted_total': acc['sum_predicted']}


@lru_cache(maxsize=32)
def analyze(model='jan_apr_LR', split='test', policy='raw', zone_id=None, borough=None,
            start_date=None, end_date=None, granularity='day'):
    overall = _acc()
    series = defaultdict(_acc)
    zones = defaultdict(_acc)
    boroughs = defaultdict(_acc)
    hours = defaultdict(_acc)
    bands = defaultdict(_acc)
    histogram = defaultdict(int)
    for row in _filtered_rows(model, split, zone_id, borough, start_date, end_date):
        y = row['label']
        p = row['prediction' if policy == 'raw' else 'prediction_clipped']
        stamp = row['pickup_hour'].isoformat(timespec='minutes') if granularity == 'hour' else row['pickup_date'].isoformat()
        band = 'zero' if y == 0 else '1–99' if y < 100 else '100–249' if y < 250 else '250+'
        bucket = max(-50, min(50, math.floor((p-y)/5)*5))
        for acc in (overall, series[stamp], zones[(row['PULocationID'], row['Borough'])],
                    boroughs[row['Borough']], hours[row['hour']], bands[band]):
            _add(acc, row, policy)
        histogram[bucket] += 1
    return {'source': source(model, split), 'model': model, 'split': split, 'policy': policy,
            'filters': {'zone_id': zone_id, 'borough': borough, 'start_date': start_date, 'end_date': end_date},
            'metrics': _finish(overall),
            'series': [{'time': key, **_finish(value)} for key, value in sorted(series.items())],
            'zones': [{'zone_id': key[0], 'borough': key[1], **_finish(value)} for key, value in sorted(zones.items())],
            'boroughs': [{'borough': key, **_finish(value)} for key, value in sorted(boroughs.items())],
            'hours': [{'hour': key, **_finish(value)} for key, value in sorted(hours.items())],
            'demand_bands': [{'band': key, **_finish(value)} for key, value in sorted(bands.items())],
            'residual_histogram': [{'lower': key, 'upper': key+5, 'n': value} for key, value in sorted(histogram.items())]}


@lru_cache(maxsize=24)
def hour_zones(model: str, split: str, policy: str, stamp: str, borough: str | None = None):
    """Replay only saved prediction rows at an exact New York local hour."""
    target = datetime.fromisoformat(stamp)
    zones = defaultdict(_acc)
    for row in _filtered_rows(model, split, None, borough, target.date().isoformat(), target.date().isoformat()):
        if row['pickup_hour'].replace(tzinfo=None) == target:
            _add(zones[(row['PULocationID'], row['Borough'])], row, policy)
    return {'time': stamp, 'model': model, 'split': split, 'policy': policy,
            'source': source(model, split),
            'zones': [{'zone_id': key[0], 'borough': key[1], **_finish(value)}
                      for key, value in sorted(zones.items())]}
