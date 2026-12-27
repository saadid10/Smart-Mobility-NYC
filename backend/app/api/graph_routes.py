"""Read-only October 2026 GraphX endpoints for Mobility Network."""

from typing import Annotated, Literal

from fastapi import APIRouter, HTTPException, Path, Query

from app.services.graph_service import graph_data, provenance, selected_edges, vertex_item

router = APIRouter(prefix='/graph', tags=['Mobility Network — October 2026'])


@router.get('/summary')
def graph_summary():
    summary, _, _, _ = graph_data()
    return {'source': provenance(), 'statistics': {
        key: summary[key] for key in ('vertices', 'edges', 'non_loop_edges', 'self_loop_edges',
                                       'graph_trips', 'self_loop_trips', 'weak_component_count',
                                       'largest_weak_component_size', 'isolated_vertex_count',
                                       'isolated_vertex_ids')}}


@router.get('/vertices')
def graph_vertices(sort: Literal['pagerank', 'in_degree', 'out_degree', 'in_trips', 'out_trips', 'id'] = Query('id'),
                   limit: int = Query(263, ge=1, le=263)):
    _, vertices, _, _ = graph_data()
    items = [vertex_item(vertex) for vertex in vertices.values()]
    items.sort(key=lambda item: (item['id'],) if sort == 'id' else (-item[sort], item['id']))
    return {'source': provenance(), 'total': len(vertices), 'sort': sort, 'items': items[:limit]}


@router.get('/vertices/{zone_id}')
def graph_vertex(zone_id: Annotated[int, Path(ge=1, le=263)]):
    _, vertices, _, _ = graph_data()
    if zone_id not in vertices:
        raise HTTPException(status_code=404, detail='TLC zone is not a GraphX vertex')
    return {'source': provenance(), 'vertex': vertex_item(vertices[zone_id])}


@router.get('/edges')
def graph_edges(zone_id: int | None = Query(None, ge=1, le=263),
                direction: Literal['in', 'out'] = Query('out'), top_n: int = Query(20, ge=1, le=100),
                offset: int = Query(0, ge=0)):
    try:
        return selected_edges(zone_id, direction, top_n, offset)
    except KeyError:
        raise HTTPException(status_code=404, detail='TLC zone is not a GraphX vertex') from None


@router.get('/vertices/{zone_id}/flows')
def graph_vertex_flows(zone_id: Annotated[int, Path(ge=1, le=263)],
                       direction: Literal['in', 'out'] = Query('out'), top_n: int = Query(20, ge=1, le=100),
                       offset: int = Query(0, ge=0)):
    try:
        return selected_edges(zone_id, direction, top_n, offset)
    except KeyError:
        raise HTTPException(status_code=404, detail='TLC zone is not a GraphX vertex') from None


@router.get('/corridors')
def graph_corridors(top_n: int = Query(20, ge=1, le=20)):
    _, _, _, corridors = graph_data()
    return {'source': provenance(), 'total': len(corridors), 'items': corridors[:top_n],
            'note': 'Directed non-loop corridors; globally ranked in the validated 6C run'}


@router.get('/pagerank')
def graph_pagerank(top_n: int = Query(10, ge=1, le=263)):
    result = graph_vertices(sort='pagerank', limit=top_n)
    result['note'] = 'Topological PageRank: directed, unweighted by trip volumes, loops excluded'
    return result


@router.get('/components')
def graph_components():
    summary, _, _, _ = graph_data()
    return {'source': provenance(), 'count': summary['weak_component_count'],
            'items': summary['weak_components'], 'isolated_vertex_ids': summary['isolated_vertex_ids'],
            'note': 'Weakly connected components; direction ignored for connectivity'}
