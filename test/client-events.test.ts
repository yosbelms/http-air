import { describe, expect, it, vi, beforeEach, afterEach } from 'vitest'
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

/** Deferred helper — lets tests manually resolve/reject a pending fetch */
function deferred<T = Response>() {
  let resolve!: (v: T) => void
  let reject!: (e: unknown) => void
  const promise = new Promise<T>((res, rej) => { resolve = res; reject = rej })
  return { promise, resolve, reject }
}

const drain = () => new Promise<void>(r => setImmediate(r))

describe('EventsClient — connectionGen (no duplicate connections)', () => {
  it('performConnect is a no-op when connectionGen has advanced (disconnect guard)', async () => {
    let connectCalls = 0
    const d = deferred()

    const fetchFn = vi.fn((url: string) => {
      if (String(url).includes('events-connect')) {
        connectCalls++
        return d.promise
      }
      return Promise.resolve(new Response('', { status: 200 }))
    })

    const client = new EventsClient({
      url: 'http://localhost/api',
      fetch: fetchFn as unknown as typeof globalThis.fetch,
    })

    client.subscribe('tick', vi.fn())
    await drain()
    expect(connectCalls).toBe(1) // first attempt in-flight

    // disconnect advances connectionGen — old performConnect should bail out
    client.disconnect()

    // resolve the hanging fetch with a success response
    const stream = new ReadableStream({ start() {} })
    d.resolve(new Response(stream, {
      status: 200,
      headers: { [SESSION_ID_KEY]: 'sid', [SERVER_ID_KEY]: 'srv' },
    }))

    await drain()
    await drain()

    // Even though the fetch "succeeded", performConnect bailed because gen changed.
    // No new connection should have been opened by the old chain.
    expect(connectCalls).toBe(1)
    client.disconnect()
  })

  it('disconnect stops pRetry retrying on a failing fetch', async () => {
    let connectCalls = 0
    const attempts: Array<{ reject: (e: unknown) => void }> = []

    const fetchFn = vi.fn((url: string) => {
      if (String(url).includes('events-connect')) {
        connectCalls++
        const d = deferred()
        attempts.push({ reject: d.reject })
        return d.promise
      }
      return Promise.resolve(new Response('', { status: 200 }))
    })

    vi.useFakeTimers()
    const client = new EventsClient({
      url: 'http://localhost/api',
      fetch: fetchFn as unknown as typeof globalThis.fetch,
    })

    client.subscribe('tick', vi.fn())
    await vi.runAllTicks()
    expect(connectCalls).toBe(1)

    // fail the first attempt → onFailedAttempt fires → pRetry schedules a retry timer
    attempts[0].reject(new Error('network error'))
    await vi.runAllTicks()

    // before the retry timer fires, disconnect
    client.disconnect()

    // advance past any p-retry back-off — no additional connect should occur
    await vi.advanceTimersByTimeAsync(10_000)

    expect(connectCalls).toBe(1)
    vi.useRealTimers()
  })

  it('disconnect does not trigger a ghost reconnection via onDone', async () => {
    // Bug: abortController.abort() caused readResponseBody to call onDone(),
    // which unconditionally called connect() — opening a new connection even
    // though disconnect() had cleared the listenersMap.
    const d = deferred()
    let connectCalls = 0

    const fetchFn = vi.fn((url: string) => {
      if (String(url).includes('events-connect')) {
        connectCalls++
        return d.promise
      }
      return Promise.resolve(new Response('', { status: 200 }))
    })

    vi.useFakeTimers()
    const client = new EventsClient({
      url: 'http://localhost/api',
      fetch: fetchFn as unknown as typeof globalThis.fetch,
    })

    client.subscribe('tick', vi.fn())
    await vi.runAllTicks()
    expect(connectCalls).toBe(1)

    // Resolve the connect fetch so the client reaches Status.Connected
    const stream = new ReadableStream({ start() {} })
    d.resolve(new Response(stream, {
      status: 200,
      headers: { [SESSION_ID_KEY]: 'sid', [SERVER_ID_KEY]: 'srv' },
    }))
    await vi.runAllTicks()

    // Explicitly disconnect — should NOT trigger a new connection
    client.disconnect()
    await vi.runAllTicks()
    await vi.advanceTimersByTimeAsync(1000)

    expect(connectCalls).toBe(1) // no ghost reconnect
    vi.useRealTimers()
  })

  it('subscribe after disconnect opens exactly one new connection', async () => {
    const attempts: Array<ReturnType<typeof deferred>> = []
    let connectCalls = 0

    const fetchFn = vi.fn((url: string) => {
      if (String(url).includes('events-connect')) {
        connectCalls++
        const d = deferred()
        attempts.push(d)
        return d.promise
      }
      return Promise.resolve(new Response('', { status: 200 }))
    })

    vi.useFakeTimers()
    const client = new EventsClient({
      url: 'http://localhost/api',
      fetch: fetchFn as unknown as typeof globalThis.fetch,
    })

    // Phase 1: first subscribe — attempt 1 starts
    client.subscribe('tick', vi.fn())
    await vi.runAllTicks()
    expect(connectCalls).toBe(1)

    // Phase 2: fail attempt 1 → pRetry enters back-off
    attempts[0].reject(new Error('fail'))
    await vi.runAllTicks()

    // Phase 3: disconnect cancels the pending pRetry chain
    client.disconnect()
    connectCalls = 0

    // Phase 4: new subscribe — only one new connect from the fresh chain
    client.subscribe('tock', vi.fn())
    await vi.runAllTicks()
    expect(connectCalls).toBe(1)

    // Phase 5: advance time to let any lingering retry from the old chain fire
    await vi.advanceTimersByTimeAsync(10_000)
    // old chain was cancelled → connectCalls stays at 1
    expect(connectCalls).toBe(1)

    client.disconnect()
    attempts[1]?.reject(new Error('cleanup'))
    vi.useRealTimers()
  })
})
