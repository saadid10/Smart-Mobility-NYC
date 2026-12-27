/** Sequential, read-only HTTP measurement. Usage: node scripts/step10a_http_benchmark.mjs [baseURL] */
const base = process.argv[2] ?? 'http://127.0.0.1:8001'
const targets = {
  overview: '/api/overview',
  demand_all: '/api/demand/analytics?month=all',
  network_edges: '/api/graph/edges?top_n=100',
  forecast_test: '/api/ai-forecast/analysis?model=jan_apr_LR&split=test&policy=raw&granularity=day',
  streaming_summary: '/api/streaming/summary',
  streaming_zones: '/api/streaming/zones?batch_id=23&scope=batch',
}
const results = {}
for (const [name,path] of Object.entries(targets)) {
  const samples = []
  for (let index=0;index<6;index++) {
    const start = performance.now()
    const response = await fetch(base+path)
    const body = await response.arrayBuffer()
    const ms = Number((performance.now()-start).toFixed(2))
    if (!response.ok) throw Error(`${name}: HTTP ${response.status}`)
    samples.push({ms,bytes:body.byteLength})
  }
  const warm = samples.slice(1).map(item=>item.ms).sort((a,b)=>a-b)
  results[name] = {path,cold_ms:samples[0].ms,warm_ms:samples.slice(1).map(item=>item.ms),
    warm_median_ms:warm[2],warm_p95_ms:warm[Math.ceil(.95*warm.length)-1],response_bytes:samples[0].bytes}
}
console.log(JSON.stringify({base,observations_per_endpoint:6,warm_observations:5,p95_method:'nearest-rank',measured_at_utc:new Date().toISOString(),results},null,2))
