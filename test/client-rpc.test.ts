import { describe, expect, it, vi } from 'vitest'
import { RpcClient } from '../lib/client/rpc'
import { createParser } from '../lib/shared/json-stream'
import { RequestMessage } from '../lib/shared/message'
import { DELIMITER } from '../lib/shared/stream-constants'

function parseRequests(body: string | null | undefined): RequestMessage[] {
  const requests: RequestMessage[] = []
  const parser = createParser<RequestMessage>({
    delimiter: DELIMITER,
    onData: data => requests.push(data),
  })
  parser.write(String(body ?? ''))
  parser.close()
  return requests
}

async function withTimeout<T>(promise: Promise<T>, ms = 500): Promise<T> {
  return Promise.race([
    promise,
    new Promise<T>((_resolve, reject) => {
      setTimeout(() => reject(new Error(`Timed out after ${ms}ms`)), ms)
    }),
  ])
}

function makeResponse(results: Array<{ index: number; result?: any; error?: any }>): Response {
  const body = results
    .map(r => JSON.stringify(r) + DELIMITER)
    .join('')
  return new Response(body, {
    status: 207,
    headers: { 'Content-Type': 'text/plain;charset=utf-8' },
  })
}

describe('RpcClient', () => {
  it('deduplicates equal calls in the same batch and resolves all callers', async () => {
    const fetchFn = vi.fn(async (_url: string, init?: RequestInit) => {
      const requests = parseRequests(init?.body as string ?? null)
      expect(requests).toHaveLength(1)
      expect(requests[0]).toMatchObject({ index: 0, method: 'double', params: [10] })

      return new Response('{"index":0,"result":20}\n\n', {
        status: 207,
        headers: { 'Content-Type': 'text/plain;charset=utf-8' },
      })
    })

    const client = new RpcClient({
      url: 'http://localhost/api',
      fetch: fetchFn as unknown as typeof globalThis.fetch,
    })

    const p1 = client.call('double', [10])
    const p2 = client.call('double', [10])

    const [a, b] = await withTimeout(Promise.all([p1, p2]))
    expect(a).toBe(20)
    expect(b).toBe(20)
    expect(fetchFn).toHaveBeenCalledTimes(1)
  })

  it('sends duplicate calls when deduplicate is disabled', async () => {
    const fetchFn = vi.fn(async (_url: string, init?: RequestInit) => {
      const requests = parseRequests(init?.body as string ?? null)
      expect(requests).toHaveLength(2)
      expect(requests.map(r => r.index)).toEqual([0, 1])

      return new Response('{"index":1,"result":"b"}\n\n{"index":0,"result":"a"}\n\n', {
        status: 207,
        headers: { 'Content-Type': 'text/plain;charset=utf-8' },
      })
    })

    const client = new RpcClient({
      url: 'http://localhost/api',
      deduplicate: false,
      fetch: fetchFn as unknown as typeof globalThis.fetch,
    })

    const p1 = client.call('same', [1])
    const p2 = client.call('same', [1])

    const [a, b] = await withTimeout(Promise.all([p1, p2]))
    expect(a).toBe('a')
    expect(b).toBe('b')
  })

  it('rejects every queued call when fetch fails', async () => {
    const fetchErr = new Error('network down')
    const fetchFn = vi.fn(async () => {
      throw fetchErr
    })

    const client = new RpcClient({
      url: 'http://localhost/api',
      fetch: fetchFn as unknown as typeof globalThis.fetch,
    })

    const results = await withTimeout(Promise.allSettled([
      client.call('a', []),
      client.call('b', []),
    ]))

    expect(results).toHaveLength(2)
    expect(results[0].status).toBe('rejected')
    expect(results[1].status).toBe('rejected')
    if (results[0].status === 'rejected') expect(results[0].reason).toBe(fetchErr)
    if (results[1].status === 'rejected') expect(results[1].reason).toBe(fetchErr)
  })

  it('flushes immediately per call when batch is false', async () => {
    const fetchFn = vi.fn(async () => makeResponse([{ index: 0, result: 1 }]))
    const client = new RpcClient({
      url: 'http://localhost/api',
      fetch: fetchFn as unknown as typeof globalThis.fetch,
      batch: false,
    })

    const p1 = client.call('inc', [0])
    const p2 = client.call('inc', [0])
    await withTimeout(Promise.all([p1, p2]))

    expect(fetchFn).toHaveBeenCalledTimes(2)
  })
})

describe('RpcClient — callSwr', () => {
  it('returns the same promise for stale and fresh when cache is empty', async () => {
    const fetchFn = vi.fn(async () => makeResponse([{ index: 0, result: 42 }]))
    const client = new RpcClient({
      url: 'http://localhost/api',
      fetch: fetchFn as unknown as typeof globalThis.fetch,
    })

    const [stale, fresh] = client.callSwr('getData', [], 5000)
    expect(stale).toBe(fresh)
    expect(await withTimeout(stale)).toBe(42)
    expect(fetchFn).toHaveBeenCalledTimes(1)
  })

  it('returns cached value without a network request when within TTL', async () => {
    const fetchFn = vi.fn(async () => makeResponse([{ index: 0, result: 42 }]))
    const client = new RpcClient({
      url: 'http://localhost/api',
      fetch: fetchFn as unknown as typeof globalThis.fetch,
    })

    // populate cache
    const [, fresh1] = client.callSwr('getData', [], 10_000)
    await withTimeout(fresh1)

    fetchFn.mockClear()

    const [stale2, fresh2] = client.callSwr('getData', [], 10_000)
    expect(await withTimeout(stale2)).toBe(42)
    expect(await withTimeout(fresh2)).toBe(42)
    expect(fetchFn).not.toHaveBeenCalled()
  })

  it('returns stale immediately and revalidates when TTL has expired', async () => {
    let call = 0
    const fetchFn = vi.fn(async () => {
      call++
      return makeResponse([{ index: 0, result: call === 1 ? 42 : 99 }])
    })
    const client = new RpcClient({
      url: 'http://localhost/api',
      fetch: fetchFn as unknown as typeof globalThis.fetch,
    })

    // populate cache with TTL=0 so it is always stale
    const [, fresh1] = client.callSwr('getData', [], 0)
    await withTimeout(fresh1)

    const [stale2, fresh2] = client.callSwr('getData', [], 0)
    expect(await withTimeout(stale2)).toBe(42)
    expect(await withTimeout(fresh2)).toBe(99)
    expect(fetchFn).toHaveBeenCalledTimes(2)
  })

  it('cancel prevents the cache from being updated after revalidation', async () => {
    let call = 0
    const fetchFn = vi.fn(async () => {
      call++
      return makeResponse([{ index: 0, result: call }])
    })
    const client = new RpcClient({
      url: 'http://localhost/api',
      fetch: fetchFn as unknown as typeof globalThis.fetch,
    })

    // populate cache (result=1)
    const [, fresh1] = client.callSwr('getData', [], 0)
    await withTimeout(fresh1)

    // cancel before revalidation settles
    const [, fresh2, cancel] = client.callSwr('getData', [], 0)
    cancel()
    await withTimeout(fresh2) // completes but cache should NOT be updated

    // third call: stale should still be 1, not 2
    const [stale3] = client.callSwr('getData', [], 10_000)
    expect(await withTimeout(stale3)).toBe(1)
  })
})
