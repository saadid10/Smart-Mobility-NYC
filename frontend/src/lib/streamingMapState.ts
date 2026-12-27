import type { ZoneDemand } from '../types/dashboard'
import type { StreamingZone } from '../services/streamingService'

/** A missing count is a verified zero only after a complete saved hourly frame exists. */
export function streamingMapDemand(index: number, saved: StreamingZone[],
                                   names: Map<number, {name: string; borough: string}>): ZoneDemand[] {
  const counts = new Map(saved.map(row => [row.zone_id, row.pickup_count]))
  return Array.from({length: 263}, (_, offset) => {
    const id = offset + 1
    const count = counts.get(id) ?? 0
    return {locationId: id, name: names.get(id)?.name ?? `TLC #${id}`, borough: names.get(id)?.borough ?? '',
            pickups: count, status: index < 0 ? 'missing' : count > 0 ? 'available' : 'zero'}
  })
}
