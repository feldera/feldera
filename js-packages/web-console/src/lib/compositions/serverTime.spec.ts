import { afterEach, beforeEach, describe, expect, it, vi } from 'vitest'
import { ServerDate } from './serverTime'

describe('ServerDate', () => {
  const clientTime = Date.parse('2026-12-08T13:00:00Z')
  // The server clock is one minute ahead of this client.
  const serverTime = clientTime + 60_000
  beforeEach(() => {
    vi.useFakeTimers({ now: clientTime })
  })
  afterEach(() => {
    vi.useRealTimers()
  })

  it('behaves like Date when constructed with an explicit value', () => {
    expect(new ServerDate(0).getTime()).toBe(0)
    expect(new ServerDate('2020-01-01T00:00:00Z').getTime()).toBe(
      Date.parse('2020-01-01T00:00:00Z')
    )
    expect(new ServerDate() instanceof Date).toBe(true)
  })

  it('applies the synced server/client offset to now()', () => {
    ServerDate.sync(serverTime)
    expect(ServerDate.now()).toBe(serverTime)
  })

  it('reflects the synced offset in a zero-argument instance', () => {
    ServerDate.sync(serverTime)
    expect(new ServerDate().getTime()).toBe(serverTime)
  })
})
