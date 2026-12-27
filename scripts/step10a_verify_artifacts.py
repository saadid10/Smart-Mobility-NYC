"""Light read-only verification of frozen scientific artifacts; no Spark imports."""

import hashlib
import json
import math
from collections import Counter, defaultdict
from pathlib import Path

import pyarrow.dataset as ds
import pyarrow.parquet as pq

ROOT = Path(__file__).resolve().parents[1]
DATA = ROOT / 'data'


def read(path):
    return json.loads(path.read_text(encoding='utf-8-sig'))


def sha(path):
    digest = hashlib.sha256()
    with path.open('rb') as stream:
        for chunk in iter(lambda: stream.read(1024 * 1024), b''):
            digest.update(chunk)
    return digest.hexdigest()


def parquet_facts(path):
    parts = sorted(path.rglob('*.parquet')) if path.is_dir() else [path]
    return {'files': len(parts), 'rows': sum(pq.ParquetFile(part).metadata.num_rows for part in parts),
            'schema': str(pq.ParquetFile(parts[0]).schema_arrow)}


def require(ok, message):
    if not ok:
        raise AssertionError(message)


result = {'source': 'read-only PyArrow footers/scans, manifests and SHA-256; no Spark', 'raw': {}, 'months': {}}
clean_manifest = read(DATA / 'processed/yellow_taxi_clean_2026_seasons_v1.parquet/_step8b_manifest.json')
grid_manifest = read(DATA / 'processed/step8c_manifest_v1.json')
geo = read(DATA / 'processed/taxi_zones_4326.geojson')
zone_ids = {int(feature['properties']['LocationID']) for feature in geo['features'] if feature.get('geometry')}
require(len(zone_ids) == 263 and not zone_ids.intersection({264, 265}), 'TLC geographic zone count or special-zone rule')
result['geographic_zones'] = len(zone_ids)
result['special_zones_without_geometry'] = sorted(int(feature['properties']['LocationID']) for feature in geo['features'] if not feature.get('geometry'))
result['geojson_sha256_matches_8c'] = sha(DATA / 'processed/taxi_zones_4326.geojson') == grid_manifest['geojson_sha256']
require(result['geojson_sha256_matches_8c'], 'GeoJSON SHA-256 mismatch')

for month in ('2026-01', '2026-04', '2026-07', '2026-10'):
    n = int(month[-2:])
    raw_path = DATA / f'raw/yellow_taxi/yellow_tripdata_{month}.parquet'
    raw = parquet_facts(raw_path)
    raw['sha256'] = sha(raw_path)
    expected = clean_manifest['months'][month]
    require(raw['rows'] == expected['raw']['rows'] and raw['sha256'] == expected['source_sha256'], f'{month} raw mismatch')
    result['raw'][month] = {'rows': raw['rows'], 'sha256_match': True,
                            'schema_fields': len(pq.ParquetFile(raw_path).schema_arrow.names)}
    clean_path = DATA / f'processed/yellow_taxi_clean_2026_seasons_v1.parquet/year=2026/month={n}'
    grid_path = DATA / f'processed/hourly_demand_2026_seasons_v1.parquet/year=2026/month={n}'
    features_path = DATA / f'processed/demand_features_2026_seasons_v1.parquet/year=2026/month={n}'
    clean, grid, features = (parquet_facts(path) for path in (clean_path, grid_path, features_path))
    metrics = grid_manifest['months'][month]
    require(clean['rows'] == expected['clean']['rows'], f'{month} clean rows')
    require(grid['rows'] == metrics['grid_metrics']['rows'], f'{month} grid rows')
    require(features['rows'] == metrics['feature_metrics']['ml_rows'], f'{month} feature rows')
    seen = set()
    pickups = zero = 0
    scanner = ds.dataset(grid_path, format='parquet').scanner(columns=['PULocationID', 'pickup_date', 'hour', 'pickup_count'], batch_size=32768)
    for batch in scanner.to_batches():
        for row in batch.to_pylist():
            key = (row['PULocationID'], row['pickup_date'], row['hour'])
            require(key not in seen and key[0] in zone_ids and 0 <= key[2] <= 23, f'{month} duplicate/invalid key')
            seen.add(key)
            pickups += row['pickup_count']
            zero += row['pickup_count'] == 0
    require(len(seen) == grid['rows'] and pickups == metrics['grid_metrics']['pickups']
            and zero == metrics['grid_metrics']['zero_demand'], f'{month} grid totals')
    result['months'][month] = {'raw': raw['rows'], 'clean': clean['rows'], 'excluded': raw['rows']-clean['rows'],
                               'eligible_pickups': pickups, 'grid_rows': grid['rows'], 'zero_cells': zero,
                               'ml_rows': features['rows'], 'unique_geographic_keys': len(seen)}
result['totals'] = {key: sum(item[key] for item in result['months'].values()) for key in
                    ('raw', 'clean', 'excluded', 'eligible_pickups', 'grid_rows', 'ml_rows')}
require(result['totals'] == {'raw': 15452332, 'clean': 15452230, 'excluded': 102,
                             'eligible_pickups': 15427659, 'grid_rows': 776376, 'ml_rows': 599640}, 'Four-month totals')

graph = DATA / 'processed/graph/2026-10'
summary = read(graph / 'analysis-20261214T200618Z-38fc67fa/graph_summary.json')
edges = ds.dataset(graph / '20261214T195654Z-a41f309d/edges_od.parquet', format='parquet').to_table(
    columns=['src', 'dst', 'trip_count', 'is_self_loop']).to_pylist()
vertices = ds.dataset(graph / 'analysis-20261214T200618Z-38fc67fa/vertex_metrics.parquet', format='parquet').to_table().to_pylist()
incoming, outgoing, in_degree, out_degree, loops = Counter(), Counter(), Counter(), Counter(), Counter()
for edge in edges:
    src, dst, count = edge['src'], edge['dst'], edge['trip_count']
    require(src in zone_ids and dst in zone_ids and count > 0, 'GraphX endpoint/volume')
    outgoing[src] += count
    incoming[dst] += count
    if src == dst:
        loops[src] += count
    else:
        out_degree[src] += 1
        in_degree[dst] += 1
for vertex in vertices:
    zone = vertex['id']
    require(vertex['in_strength'] == incoming[zone] and vertex['out_strength'] == outgoing[zone]
            and vertex['in_degree'] == in_degree[zone] and vertex['out_degree'] == out_degree[zone]
            and vertex['self_loop_trips'] == loops[zone], f'GraphX vertex {zone}')
require(len(edges) == summary['edges'] == 37135 and len(vertices) == summary['vertices'] == 263, 'GraphX size')
require(sum(edge['trip_count'] for edge in edges) == summary['graph_trips'] == 4337309, 'GraphX conservation')
require(sum(edge['src'] == edge['dst'] for edge in edges) == summary['self_loop_edges'] == 247, 'GraphX loops')
result['graph'] = {'vertices': len(vertices), 'edges': len(edges), 'non_loop_edges': summary['non_loop_edges'],
                   'trips': summary['graph_trips'], 'loops': summary['self_loop_edges'],
                   'weak_components': summary['weak_component_count'], 'isolated': summary['isolated_vertex_count'],
                   'vertex_degree_strength_checks': len(vertices), 'pagerank_top_zone': summary['top_pagerank_topology'][0]['id']}

protocol = read(DATA / 'processed/step8e_v1/protocol_frozen.json')
metrics = read(DATA / 'processed/step8e_v1/metrics.json')
evaluation_manifest = read(DATA / 'processed/step8e_v1/evaluation_manifest.json')
import_manifest = read(DATA / 'processed/step8d_colab_v1/import_manifest.json')
selected_checkpoint = DATA / 'processed/step8d_colab_v1/checkpoints/jan_apr_LR.zip'
require(sha(DATA / 'processed/step8e_v1/protocol_frozen.json') == evaluation_manifest['protocol_frozen_sha256'], 'Frozen protocol SHA')
require(sha(DATA / 'processed/step8c_manifest_v1.json') == evaluation_manifest['source_8c_manifest_sha256'], '8C manifest SHA')
require(sha(ROOT / import_manifest['source_zip']) == import_manifest['source_zip_sha256']
        == evaluation_manifest['source_8d_zip_sha256'], '8D source archive SHA')
require(sha(ROOT / import_manifest['executed_notebook']) == import_manifest['executed_notebook_sha256'], 'Executed notebook SHA')
require(sha(selected_checkpoint) == next(item['zip_sha256'] for item in import_manifest['checkpoints']
                                         if item['name'] == 'jan_apr_LR'), 'Selected model checkpoint SHA')
selected_outputs = [item for item in evaluation_manifest['output_files']
                    if 'predictions/jan_apr_LR/test/' in item['path'] or item['path'].endswith('/metrics.json')]
for item in selected_outputs:
    path = ROOT / item['path']
    require(path.stat().st_size == item['bytes'] and sha(path) == item['sha256'], f'8E output SHA: {item["path"]}')
result['scientific_sha256'] = {'protocol': True, '8c_manifest': True, '8d_archive': True,
                              'executed_notebook': True, 'selected_checkpoint': True,
                              'selected_test_output_files': len(selected_outputs)}
require(protocol['selected_model'] == metrics['selected_model'] == 'jan_apr_LR' and protocol['no_refit']
        and protocol['no_model_reselection_on_test'], 'Frozen model protocol')
test = ds.dataset(DATA / 'processed/step8e_v1/predictions/jan_apr_LR/test', format='parquet').scanner(
    columns=['PULocationID', 'pickup_date', 'hour', 'label', 'prediction', 'prediction_clipped'], batch_size=8192)
acc = {'n': 0, 'y': 0., 'y2': 0., 'raw_abs': 0., 'raw_sq': 0., 'clip_abs': 0., 'clip_sq': 0., 'negatives': 0}
keys = set()
for batch in test.to_batches():
    for row in batch.to_pylist():
        key = (row['PULocationID'], row['pickup_date'], row['hour'])
        require(key not in keys and key[0] in zone_ids, 'ML test key')
        keys.add(key)
        y, raw, clip = row['label'], row['prediction'], row['prediction_clipped']
        require(clip == max(0., raw), 'Prediction clipping policy')
        acc['n'] += 1
        acc['y'] += y
        acc['y2'] += y*y
        acc['raw_abs'] += abs(raw-y)
        acc['raw_sq'] += (raw-y)**2
        acc['clip_abs'] += abs(clip-y)
        acc['clip_sq'] += (clip-y)**2
        acc['negatives'] += raw < 0
sst = acc['y2'] - acc['y']**2/acc['n']
observed = {'n': acc['n'], 'mae': acc['raw_abs']/acc['n'], 'rmse': math.sqrt(acc['raw_sq']/acc['n']),
            'r2': 1-acc['raw_sq']/sst, 'clipped_mae': acc['clip_abs']/acc['n'],
            'clipped_rmse': math.sqrt(acc['clip_sq']/acc['n']), 'clipped_r2': 1-acc['clip_sq']/sst,
            'negative_count': acc['negatives']}
expected = next(row for row in metrics['rows'] if row['name'] == 'jan_apr_LR' and row['split'] == 'test')
for key, value in observed.items():
    require(abs(value-expected[key]) < 1e-8, f'ML {key} disagrees with export')
result['ml_test'] = observed
result['ml_protocol'] = {'selected_model': protocol['selected_model'], 'validation_rows': protocol['expected_rows']['validation'],
                         'test_rows': protocol['expected_rows']['test'], 'no_refit': protocol['no_refit']}

export = DATA / 'streaming_replay/monitor_exports/step7D_20261215T143653Z_938c2ad4'
monitor, frames, audit, manifest = (read(export / name) for name in ('monitor.json', 'frames.json', 'audit.json', 'manifest.json'))
for name, facts in manifest['files'].items():
    require(sha(export / name) == facts['sha256'] and (export / name).stat().st_size == facts['bytes'], f'7D {name} SHA')
require([row['batch_id'] for row in monitor['batches']] == list(range(24))
        and [row['batch_id'] for row in frames['frames']] == list(range(24)), 'Streaming sequence')
for batch, frame in zip(monitor['batches'], frames['frames']):
    require(frame['cumulative_events'] == batch['cumulative_events']
            and sum(row['pickup_count'] for row in frame['zone_hour_counts']) == batch['cumulative_eligible'],
            f'Streaming frame {batch["batch_id"]}')
require((audit['events'], audit['eligible'], audit['excluded'], audit['commits'], audit['offsets'], audit['detailed_cells'])
        == (145831, 145634, 197, 24, 24, 3332), '7D final audit')
result['streaming'] = {'events': audit['events'], 'eligible': audit['eligible'], 'excluded': audit['excluded'],
                       'batches': len(monitor['batches']), 'commits': audit['commits'], 'offsets': audit['offsets'],
                       'cells': audit['detailed_cells'], 'different_cells': monitor['comparison']['different_cells'],
                       'controlled_stop_after': audit['controlled_stop_after_batch'], 'resume_first': audit['resume_first_batch'],
                       'recorded_trigger_ms_min': min(row['trigger_duration_ms'] for row in monitor['batches']),
                       'recorded_trigger_ms_max': max(row['trigger_duration_ms'] for row in monitor['batches'])}
print(json.dumps(result, indent=2, ensure_ascii=False))
