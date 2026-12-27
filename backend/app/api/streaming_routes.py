"""Historical Structured Streaming replay API. Never starts a Spark process."""

from fastapi import APIRouter, HTTPException, Query

from app.services.streaming_service import EXPORT, saved_export, zone_totals

router = APIRouter(prefix='/streaming', tags=['Streaming Monitor — historical October 2026'])


@router.get('/summary')
def summary():
    monitor, _, audit = saved_export()
    return {'source': str(EXPORT.relative_to(EXPORT.parents[3])).replace('\\', '/'),
            'dataset_kind': monitor['dataset_kind'], 'simulation_notice': monitor['simulation_notice'],
            'historical_period': monitor['historical_period'], 'run_status': monitor['run_status'],
            'kpis': monitor['kpis'], 'animation': monitor['animation'],
            'commits': audit['commits'], 'detailed_cells': audit['detailed_cells']}


@router.get('/batches')
def batches():
    monitor, _, _ = saved_export()
    return {'items': [{**row, 'commit_state': 'committed'} for row in monitor['batches']],
            'total': len(monitor['batches'])}


@router.get('/batches/{batch_id}')
def batch(batch_id: int):
    monitor, frames, _ = saved_export()
    if not 0 <= batch_id < len(frames):
        raise HTTPException(404, 'No saved micro-batch with this ID')
    return {'batch': {**monitor['batches'][batch_id], 'commit_state': 'committed'}, 'frame_status': frames[batch_id]['status'],
            'zones': zone_totals(batch_id, 'batch')}


@router.get('/timeline')
def timeline():
    monitor, _, audit = saved_export()
    return {'date': '2026-10-01', 'timezone': 'America/New_York',
            'items': [{'batch_id': row['batch_id'], 'historical_hour': row['historical_hour'],
                       'events': row['events'], 'eligible': row['eligible'], 'excluded': row['excluded'],
                       'cumulative_events': row['cumulative_events'], 'phase': row['phase']}
                      for row in monitor['batches']],
            'controlled_stop_after_batch': audit['controlled_stop_after_batch'],
            'resume_first_batch': audit['resume_first_batch']}


@router.get('/zones')
def zones(batch_id: int = Query(..., ge=0, le=23), scope: str = Query('batch', pattern='^(batch|cumulative)$')):
    monitor, _, _ = saved_export()
    return {'batch_id': batch_id, 'historical_hour': monitor['batches'][batch_id]['historical_hour'],
            'scope': scope, 'items': zone_totals(batch_id, scope)}


@router.get('/zones/{zone_id}/series')
def zone_series(zone_id: int):
    if not 1 <= zone_id <= 263:
        raise HTTPException(404, 'Unknown geographic TLC zone')
    monitor, frames, _ = saved_export()
    items = []
    for batch, frame in zip(monitor['batches'], frames):
        cumulative = sum(row['pickup_count'] for row in frame['zone_hour_counts'] if row['zone_id'] == zone_id)
        current = sum(row['pickup_count'] for row in frame['zone_hour_counts']
                      if row['zone_id'] == zone_id and row['hour'] == batch['historical_hour'])
        items.append({'batch_id': batch['batch_id'], 'historical_hour': batch['historical_hour'],
                      'pickup_count': current, 'cumulative_pickups': cumulative})
    return {'zone_id': zone_id, 'items': items}


@router.get('/recovery')
def recovery():
    monitor, _, audit = saved_export()
    return {'checkpoint': monitor['checkpoint'], 'controlled_stop_after_batch': audit['controlled_stop_after_batch'],
            'resume_first_batch': audit['resume_first_batch'], 'commits': audit['commits'],
            'offsets': audit['offsets'], 'source_logs': audit['source_logs'],
            'source_input_row_equality': audit['source_input_row_equality'],
            'increment_per_file_equality': audit['increment_per_file_equality'],
            'scope': 'Local historical replay; controlled stop after 12 micro-batches and restart with the same checkpoint. No abrupt failure test.'}


@router.get('/consistency')
def consistency():
    monitor, _, audit = saved_export()
    return {'comparison': monitor['comparison'], 'audit': {key: audit[key] for key in (
        'events', 'eligible', 'excluded', 'sum_batch_deltas', 'bad_time', 'detailed_cells',
        'geographic_zone_hour_cells', 'source_batch_stream_cell_equality',
        'increment_per_file_equality', 'commits', 'offsets')},
        'scope': 'Independent batch versus streaming comparison on one local historical day; controlled stop and checkpoint restart.'}
