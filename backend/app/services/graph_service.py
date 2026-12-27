"""Read the validated October 2026 GraphX exports without starting Spark."""

import json
from dataclasses import dataclass
from functools import lru_cache

import pyarrow.dataset as ds

from app.core.config import GRAPH_ANALYSIS, GRAPH_EXPORT


@dataclass(frozen=True, slots=True)
class Edge:
    src: int
    dst: int
    trips: int
    loop: bool


def _records(path, columns):
    table = ds.dataset(path, format='parquet').to_table(columns=columns)
    return [dict(zip(columns, values)) for values in zip(*(table[name].to_pylist() for name in columns))]


@lru_cache(maxsize=1)
def graph_data():
    summary = json.loads((GRAPH_ANALYSIS / 'graph_summary.json').read_text(encoding='utf-8'))
    metrics = _records(GRAPH_ANALYSIS / 'vertex_metrics.parquet',
                       ['id', 'Zone', 'Borough', 'in_degree', 'out_degree', 'in_strength',
                        'out_strength', 'self_loop_trips', 'pagerank_topology', 'component_id', 'is_isolated'])
    positions = _records(GRAPH_EXPORT / 'vertices.parquet', ['id', 'centroid_lon', 'centroid_lat', 'area_km2'])
    position_by_id = {int(item['id']): item for item in positions}
    vertices = {}
    for metric in metrics:
        zone_id = int(metric['id'])
        vertices[zone_id] = {**metric, **position_by_id[zone_id]}
    rows = _records(GRAPH_EXPORT / 'edges_od.parquet', ['src', 'dst', 'trip_count', 'is_self_loop'])
    edges = tuple(Edge(int(row['src']), int(row['dst']), int(row['trip_count']), bool(row['is_self_loop']))
                  for row in rows)
    corridors = _records(GRAPH_ANALYSIS / 'top_corridors.parquet',
                         ['rank', 'src', 'dst', 'src_zone', 'dst_zone', 'src_borough', 'dst_borough',
                          'trip_count', 'share_graph_trips'])
    if (len(vertices), len(edges), sum(edge.trips for edge in edges), sum(edge.loop for edge in edges)) != (
            summary['vertices'], summary['edges'], summary['graph_trips'], summary['self_loop_edges']):
        raise ValueError('GraphX Parquet counts disagree with the validated summary')
    return summary, vertices, edges, corridors


def provenance():
    return {'period': '2026-10', 'scope': 'October 2026 only; directed TLC OD graph',
            'source_export': 'data/processed/graph/2026-10/20261214T195654Z-a41f309d',
            'source_analysis': 'data/processed/graph/2026-10/analysis-20261214T200618Z-38fc67fa',
            'metrics_note': 'GraphX global metrics are fixed; filters do not recalculate them'}


def vertex_item(vertex):
    return {'id': int(vertex['id']), 'name': vertex['Zone'], 'borough': vertex['Borough'],
            'lon': float(vertex['centroid_lon']), 'lat': float(vertex['centroid_lat']),
            'area_km2': float(vertex['area_km2']), 'in_degree': int(vertex['in_degree']),
            'out_degree': int(vertex['out_degree']), 'in_trips': int(vertex['in_strength']),
            'out_trips': int(vertex['out_strength']), 'loop_trips': int(vertex['self_loop_trips']),
            'pagerank': float(vertex['pagerank_topology']), 'component_id': int(vertex['component_id']),
            'isolated': bool(vertex['is_isolated'])}


def edge_item(edge, vertices):
    src, dst = vertices[edge.src], vertices[edge.dst]
    return {'src': edge.src, 'dst': edge.dst, 'src_name': src['Zone'], 'dst_name': dst['Zone'],
            'src_borough': src['Borough'], 'dst_borough': dst['Borough'],
            'src_lon': src['centroid_lon'], 'src_lat': src['centroid_lat'],
            'dst_lon': dst['centroid_lon'], 'dst_lat': dst['centroid_lat'],
            'trip_count': edge.trips, 'is_self_loop': edge.loop}


def selected_edges(zone_id=None, direction='out', top_n=20, offset=0):
    summary, vertices, edges, _ = graph_data()
    if zone_id is not None and zone_id not in vertices:
        raise KeyError(zone_id)
    if zone_id is None:
        candidates = [edge for edge in edges if not edge.loop]
    elif direction == 'in':
        candidates = [edge for edge in edges if edge.dst == zone_id and not edge.loop]
    else:
        candidates = [edge for edge in edges if edge.src == zone_id and not edge.loop]
    candidates.sort(key=lambda edge: (-edge.trips, edge.src, edge.dst))
    items = [edge_item(edge, vertices) for edge in candidates[offset:offset + top_n]]
    return {'source': provenance(), 'zone_id': zone_id, 'direction': direction if zone_id is not None else 'global',
            'available_connections': len(candidates), 'visible_connections': len(items), 'offset': offset,
            'visible_trips': sum(item['trip_count'] for item in items),
            'loop_trips_excluded_from_lines': (int(vertices[zone_id]['self_loop_trips']) if zone_id is not None
                                               else summary['self_loop_trips']),
            'items': items}
