import { describe, expect, it, vi } from 'vitest'
import { Router, ServerReq, ServerRes } from '../lib/server/router'

function createReq(url: string): ServerReq {
  return {
    getHeader: () => '',
    getUrl: () => url,
    getMethod: () => 'POST',
    getBody: () => '',
    getRaw: () => null,
  }
}

function createRes() {
  let status: number | undefined
  let ended = false

  const res: ServerRes = {
    write: () => true,
    isClosed: () => false,
    writeHead: (code: number) => {
      status = code
    },
    flushHeaders: () => {},
    onClose: () => {},
    end: () => {
      ended = true
    },
    destroy: () => {},
    getRaw: () => null,
  }

  return {
    res,
    getStatus: () => status,
    isEnded: () => ended,
  }
}

describe('Router', () => {
  it('routes requests by action query param', () => {
    const router = new Router()
    const handler = vi.fn((_req: ServerReq, res: ServerRes) => res.end())
    router.setHandler('rpc', handler)
    const out = createRes()

    router.handleHttp(createReq('/api?action=rpc'), out.res)

    expect(handler).toHaveBeenCalledTimes(1)
    expect(out.isEnded()).toBe(true)
  })

  it('returns 400 for unknown actions', () => {
    const router = new Router()
    const out = createRes()

    router.handleHttp(createReq('/api?action=missing'), out.res)

    expect(out.getStatus()).toBe(400)
    expect(out.isEnded()).toBe(true)
  })
})
