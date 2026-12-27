import { useCallback, useEffect, useRef, useState } from 'react'
import { streamingService } from '../services/streamingService'
import type { StreamingBatch, StreamingConsistency, StreamingRecovery, StreamingSummary, StreamingZone, ZoneScope } from '../services/streamingService'

interface Frame { index: number; scope: ZoneScope; zones: StreamingZone[] }

export function useStreamingReplay() {
  const [summary, setSummary] = useState<StreamingSummary | null>(null)
  const [batches, setBatches] = useState<StreamingBatch[]>([])
  const [recovery, setRecovery] = useState<StreamingRecovery | null>(null)
  const [consistency, setConsistency] = useState<StreamingConsistency | null>(null)
  const [frame, setFrame] = useState<Frame>({ index: -1, scope: 'batch', zones: [] })
  const [playing, setPlaying] = useState(false)
  const [speed, setSpeed] = useState(1)
  const [loading, setLoading] = useState(true)
  const [pending, setPending] = useState(false)
  const [error, setError] = useState<string | null>(null)
  const [retry, setRetry] = useState(0)
  const cache = useRef(new Map<string, StreamingZone[]>())
  const request = useRef(0)

  useEffect(() => {
    const controller = new AbortController()
    Promise.all([streamingService.summary(controller.signal), streamingService.batches(controller.signal), streamingService.recovery(controller.signal), streamingService.consistency(controller.signal)])
      .then(([s, b, r, c]) => { if (b.items.length !== 24 || b.items.some((item, i) => item.batch_id !== i)) throw new Error('Incomplete saved replay sequence'); setSummary(s); setBatches(b.items); setRecovery(r); setConsistency(c); setLoading(false) })
      .catch(reason => { if (controller.signal.aborted) return; setError(reason instanceof Error ? reason.message : String(reason)); setLoading(false) })
    return () => controller.abort()
  }, [retry])

  const seek = useCallback(async (index: number, scope: ZoneScope = frame.scope) => {
    if (index < -1 || index > 23) return
    const token = ++request.current
    setPending(true)
    if (index === -1) { setFrame({ index: -1, scope, zones: [] }); setPending(false); return }
    const key = `${index}:${scope}`
    try {
      let zones = cache.current.get(key)
      if (!zones) { zones = (await streamingService.zones(index, scope)).items; cache.current.set(key, zones) }
      if (request.current !== token) return
      setFrame({ index, scope, zones }); setPending(false); setError(null)
    } catch (reason) {
      if (request.current !== token) return
      setPending(false); setPlaying(false); setError(reason instanceof Error ? reason.message : String(reason))
    }
  }, [frame.scope])

  useEffect(() => {
    if (!playing || !batches.length) return
    if (frame.index >= batches.length - 1) { const id = window.setTimeout(() => setPlaying(false), 0); return () => window.clearTimeout(id) }
    const id = window.setTimeout(() => { void seek(frame.index + 1) }, 1200 / speed)
    return () => window.clearTimeout(id)
  }, [playing, frame.index, speed, batches.length, seek])
  useEffect(() => () => { request.current += 1 }, [])

  return { summary, batches, recovery, consistency, frame, playing, speed, loading, pending, error,
    play: () => { if (frame.index === 23) void seek(-1); setPlaying(true) }, pause: () => { request.current += 1; setPending(false); setPlaying(false) },
    reset: () => { setPlaying(false); void seek(-1) },
    seek: (index: number) => { setPlaying(false); void seek(index) },
    setScope: (scope: ZoneScope) => { void seek(frame.index, scope) }, setSpeed,
    retry: () => { setError(null); setLoading(true); setRetry(value => value + 1) } }
}
