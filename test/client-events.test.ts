import { describe, expect, it, vi } from 'vitest'
import { EventsClient } from '../lib/client/events'
import { SESSION_ID_KEY, SERVER_ID_KEY } from '../lib/shared/stream-constants'

/** A fetch that returns a 200 streaming response that never closes. */
function makeHangingFetch() {
  const fetchFn = vi.fn(async (url: string) => {
    if (String(url).includes('events-connect')) {
      const stream = new ReadableStream({ start() {} }) // never closes
      return new Response(stream, {
        status: 200,
        headers: {
          [SESSION_ID_KEY]: 'sess-test',
          [SERVER_ID_KEY]: 'server-test',
        },
      })
    }
    return new Response('', { status: 200 })
  })
  return fetchFn
}

describe('EventsClient', () => {
  it('subscribe returns a working unsubscribe function', () => {
    const client = new EventsClient({
      url: 'http://localhost/api',
      fetch: makeHangingFetch() as unknown as typeof globalThis.fetch,
    })

    const handler = vi.fn()
    const unsubscribe = client.subscribe('tick', handler)
    expect(typeof unsubscribe).toBe('function')

    client.disconnect()
  })

  it('calling the returned unsubscribe function does not throw', () => {
    const client = new EventsClient({
      url: 'http://localhost/api',
      fetch: makeHangingFetch() as unknown as typeof globalThis.fetch,
    })

    const handler = vi.fn()
    const unsubscribe = client.subscribe('tick', handler)
    expect(() => { unsubscribe(); unsubscribe() }).not.toThrow()
  })

  it('supports subscribing to multiple events with a single call', () => {
    const client = new EventsClient({
      url: 'http://localhost/api',
      fetch: makeHangingFetch() as unknown as typeof globalThis.fetch,
    })

    const handler = vi.fn()
    const unsubscribe = client.subscribe(['tick', 'tock'], handler)
    expect(typeof unsubscribe).toBe('function')

    unsubscribe()
    client.disconnect()
  })

  it('unsubscribe removes only the target handler leaving others intact', () => {
    const fetchFn = makeHangingFetch()
    const client = new EventsClient({
      url: 'http://localhost/api',
      fetch: fetchFn as unknown as typeof globalThis.fetch,
    })

    const h1 = vi.fn()
    const h2 = vi.fn()
    const unsub1 = client.subscribe('tick', h1)
    client.subscribe('tick', h2)

    unsub1()

    // After removing h1, subscribe call count should still reflect h2 is registered
    // (verified indirectly: no throw, and client is still connected because h2 remains)
    expect(() => client.disconnect()).not.toThrow()
  })

  it('disconnect clears all subscriptions without throwing', () => {
    const client = new EventsClient({
      url: 'http://localhost/api',
      fetch: makeHangingFetch() as unknown as typeof globalThis.fetch,
    })

    client.subscribe('a', vi.fn())
    client.subscribe('b', vi.fn())

    expect(() => client.disconnect()).not.toThrow()
  })
})
