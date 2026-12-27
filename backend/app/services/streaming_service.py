"""Read-only consultation of the validated step 7D historical monitor export."""

import json
from functools import lru_cache

from app.core.config import PROJECT_ROOT

EXPORT = PROJECT_ROOT / 'data' / 'streaming_replay' / 'monitor_exports' / 'step7D_20261215T143653Z_938c2ad4'


@lru_cache(maxsize=1)
def saved_export():
    def read(name):
        return json.loads((EXPORT / name).read_text(encoding='utf-8'))

    monitor, frames, audit = read('monitor.json'), read('frames.json'), read('audit.json')
    batches = monitor['batches']
    states = frames['frames']
    if len(batches) != 24 or len(states) != 24 or [b['batch_id'] for b in batches] != list(range(24)):
        raise ValueError('Step 7D micro-batch sequence is incomplete')
    if [f['batch_id'] for f in states] != list(range(24)):
        raise ValueError('Step 7D frame sequence is incomplete')
    for batch, frame in zip(batches, states):
        if (batch['cumulative_events'], batch['cumulative_eligible'], batch['cumulative_excluded']) != (
                frame['cumulative_events'], frame['cumulative_eligible'], frame['cumulative_excluded']):
            raise ValueError(f'Batch {batch["batch_id"]} counters disagree with saved frame')
    if (states[-1]['cumulative_events'], states[-1]['cumulative_eligible'], states[-1]['cumulative_excluded']) != (
            audit['events'], audit['eligible'], audit['excluded']):
        raise ValueError('Final frame disagrees with independent step 7D audit')
    return monitor, states, audit


def zone_totals(batch_id: int, scope: str):
    monitor, frames, _ = saved_export()
    frame = frames[batch_id]
    hour = monitor['batches'][batch_id]['historical_hour']
    totals = {}
    for row in frame['zone_hour_counts']:
        if scope == 'batch' and row['hour'] != hour:
            continue
        zone = row['zone_id']
        totals[zone] = totals.get(zone, 0) + row['pickup_count']
    expected = monitor['batches'][batch_id]['eligible'] if scope == 'batch' else frame['cumulative_eligible']
    if sum(totals.values()) != expected:
        raise ValueError(f'Batch {batch_id} geographic sum disagrees with saved counters')
    return [{'zone_id': zone, 'pickup_count': count} for zone, count in sorted(totals.items())]
