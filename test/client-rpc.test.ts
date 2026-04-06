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

