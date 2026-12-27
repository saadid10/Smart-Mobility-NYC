import type { Borough, GeographicFeature, GeographicFeatures, ZoneDemand } from '../types/dashboard'

export async function withAbortTimeout<T>(operation: (signal: AbortSignal) => Promise<T>, milliseconds: number): Promise<T> {
  const controller = new AbortController()
  let timer: ReturnType<typeof setTimeout> | undefined
  const deadline = new Promise<never>((_, reject) => {
    timer = setTimeout(() => { controller.abort(); reject(new Error(`Request timed out after ${milliseconds} ms`)) }, milliseconds)
  })
  try { return await Promise.race([operation(controller.signal), deadline]) }
  finally { clearTimeout(timer) }
}

export function geographicTlcFeatures(geojson: GeographicFeatures): GeographicFeature[] {
  const geographic = geojson.features.filter(feature => feature.geometry != null)
  const ids = new Set(geographic.map(feature => feature.properties.LocationID))
  if (geographic.length !== 263 || ids.size !== 263) throw new Error(`Expected 263 distinct TLC geometries, received ${geographic.length} geometries and ${ids.size} IDs`)
  return geographic
}

export function zoneMapState(feature: GeographicFeature, demand: ZoneDemand | undefined,
                             selectedZone: number | null, boroughFilter?: Borough) {
  const outside = (boroughFilter !== undefined && feature.properties.Borough !== boroughFilter) ||
    (selectedZone !== null && feature.properties.LocationID !== selectedZone)
  return { pickups: demand?.pickups ?? 0,
    status: outside ? 'outside' : demand?.status ?? 'missing' }
}
