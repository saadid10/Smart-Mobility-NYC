from fastapi.testclient import TestClient

from app.main import app
from app.services.graph_service import graph_data

client = TestClient(app)


def test_graph_summary_and_parquet_conservation():
    response = client.get('/api/graph/summary')
    assert response.status_code == 200
    data = response.json()
    stats = data['statistics']
    assert data['source']['period'] == '2026-10'
    assert (stats['vertices'], stats['edges'], stats['graph_trips']) == (263, 37_135, 4_337_309)
    assert (stats['self_loop_edges'], stats['self_loop_trips']) == (247, 171_843)
    assert (stats['weak_component_count'], stats['isolated_vertex_count']) == (6, 5)
    _, vertices, edges, _ = graph_data()
    assert len(vertices) == 263 and len(edges) == 37_135
    assert sum(edge.trips for edge in edges) == stats['graph_trips']
    assert sum(edge.loop for edge in edges) == stats['self_loop_edges']
    assert sum(edge.trips for edge in edges if edge.loop) == stats['self_loop_trips']
    assert sum(item['in_strength'] for item in vertices.values()) == stats['graph_trips']
    assert sum(item['out_strength'] for item in vertices.values()) == stats['graph_trips']


def test_corridors_and_pagerank_are_distinct_rankings():
    corridors = client.get('/api/graph/corridors').json()['items']
    assert len(corridors) == 20
    assert (corridors[0]['src'], corridors[0]['dst'], corridors[0]['trip_count']) == (237, 236, 29_766)
    assert (corridors[1]['src'], corridors[1]['dst'], corridors[1]['trip_count']) == (236, 237, 25_542)
    assert all(item['src'] != item['dst'] for item in corridors)
    ranks = client.get('/api/graph/pagerank', params={'top_n': 10}).json()['items']
    assert [item['id'] for item in ranks[:3]] == [132, 231, 162]
    assert abs(ranks[0]['pagerank'] - 1.6984669599328925) < 1e-12
    assert all(ranks[i]['pagerank'] >= ranks[i + 1]['pagerank'] for i in range(9))
    assert ranks[0]['out_trips'] < client.get('/api/graph/vertices/237').json()['vertex']['out_trips']


def test_incoming_outgoing_edges_loops_and_isolates():
    vertex = client.get('/api/graph/vertices/132').json()['vertex']
    incoming = client.get('/api/graph/vertices/132/flows', params={'direction': 'in', 'top_n': 100}).json()
    outgoing = client.get('/api/graph/vertices/132/flows', params={'direction': 'out', 'top_n': 100}).json()
    assert incoming['available_connections'] == vertex['in_degree']
    assert outgoing['available_connections'] == vertex['out_degree']
    assert all(item['dst'] == 132 and not item['is_self_loop'] for item in incoming['items'])
    assert all(item['src'] == 132 and not item['is_self_loop'] for item in outgoing['items'])
    assert incoming['loop_trips_excluded_from_lines'] == vertex['loop_trips']
    assert outgoing['loop_trips_excluded_from_lines'] == vertex['loop_trips']
    next_page = client.get('/api/graph/vertices/132/flows', params={'direction': 'out', 'top_n': 100, 'offset': 100}).json()
    assert next_page['offset'] == 100 and next_page['items'][0]['trip_count'] <= outgoing['items'][-1]['trip_count']
    components = client.get('/api/graph/components').json()
    assert [item['size'] for item in components['items']] == [258, 1, 1, 1, 1, 1]
    assert components['isolated_vertex_ids'] == [103, 104, 105, 110, 199]
    isolated = client.get('/api/graph/vertices/103').json()['vertex']
    assert isolated['isolated'] and isolated['in_degree'] == isolated['out_degree'] == 0
    assert client.get('/api/graph/vertices/103/flows').json()['items'] == []


def test_global_edge_limit_and_invalid_filters():
    data = client.get('/api/graph/edges', params={'top_n': 10}).json()
    assert len(data['items']) == 10 and data['available_connections'] == 36_888
    assert data['loop_trips_excluded_from_lines'] == 171_843
    assert client.get('/api/graph/edges', params={'top_n': 37_135}).status_code == 422
    assert client.get('/api/graph/corridors', params={'top_n': 21}).status_code == 422
    assert client.get('/api/graph/vertices/264').status_code == 422
