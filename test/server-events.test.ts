import { afterEach, describe, expect, it, vi } from 'vitest'
import { EventsServer } from '../lib/server/events'
import { Router, ServerReq, ServerRes } from '../lib/server/router'
import { DELIMITER, HEARTBEAT_INTERVAL_MS, SESSION_ID_KEY } from '../lib/shared/stream-constants'

function createReq(action: string, sessionId = '', body = ''): ServerReq {
  return {
    getHeader: (key: string) => (key === SESSION_ID_KEY ? sessionId : ''),
    getUrl: () => `/api?action=${action}`,
    getMethod: () => 'POST',
    getBody: () => body,
    getRaw: () => null,
  }
}

function createRes() {
  let status: number | undefined
  let headers: Record<string, string> = {}
  let closed = false
  const writes: string[] = []
  let closeCallback: (() => void) | undefined

  const res: ServerRes = {
    write: (content: string) => { writes.push(content); return true },
    isClosed: () => closed,
    writeHead: (code, h) => { status = code; headers = { ...h as Record<string, string> } },
    flushHeaders: () => {},
    onClose: (cb) => { closeCallback = cb as () => void },
    end: () => { closed = true },
    destroy: () => { closed = true },
    getRaw: () => null,
  }

  return {
    res,
    triggerClose: () => { closed = true; closeCallback?.() },
    getStatus: () => status,
    getHeaders: () => headers,
    getWrites: () => writes,
  }
}

function getSessionId(out: ReturnType<typeof createRes>): string {
  return out.getHeaders()[SESSION_ID_KEY] ?? ''
}

describe('EventsServer', () => {
  afterEach(() => {
    vi.useRealTimers()
  })

  it('responds with 200 and assigns a session id on connect', () => {
    vi.useFakeTimers()
    const router = new Router()
    new EventsServer(router)
    const out = createRes()

    router.handleHttp(createReq('events-connect'), out.res)

    expect(out.getStatus()).toBe(200)
    expect(getSessionId(out).length).toBeGreaterThan(0)
  })

  it('delivers a notify to a subscribed session', async () => {
    vi.useFakeTimers()
    const router = new Router()
    const events = new EventsServer(router)
    const out = createRes()

    router.handleHttp(createReq('events-connect'), out.res)
    const sessionId = getSessionId(out)

    router.handleHttp(
      createReq('events-subscribe', sessionId, '{"name":"tick"}\n\n'),
      createRes().res,
    )

    events.notify('tick', { v: 1 })
    await Promise.resolve()
    await Promise.resolve()

    const body = out.getWrites().join('')
    expect(body).toContain('"type":"event"')
    expect(body).toContain('"name":"tick"')
    expect(body).toContain('"v":1')
  })

  it('does not deliver events after unsubscribe', async () => {
    vi.useFakeTimers()
    const router = new Router()
    const events = new EventsServer(router)
    const out = createRes()

    router.handleHttp(createReq('events-connect'), out.res)
    const sessionId = getSessionId(out)

    router.handleHttp(
      createReq('events-subscribe', sessionId, '{"name":"tick"}\n\n'),
      createRes().res,
    )
    router.handleHttp(
      createReq('events-unsubscribe', sessionId, '{"name":"tick"}\n\n'),
      createRes().res,
    )

    events.notify('tick', { v: 1 })
    await Promise.resolve()
    await Promise.resolve()

    expect(out.getWrites().join('')).not.toContain('"name":"tick"')
  })

  it('notifies only the subscribed session when multiple sessions are connected', async () => {
    vi.useFakeTimers()
    const router = new Router()
    const events = new EventsServer(router)
    const out1 = createRes()
    const out2 = createRes()

    router.handleHttp(createReq('events-connect'), out1.res)
    const sessionId1 = getSessionId(out1)

    router.handleHttp(createReq('events-connect'), out2.res)

    // only session1 subscribes
    router.handleHttp(
      createReq('events-subscribe', sessionId1, '{"name":"tick"}\n\n'),
      createRes().res,
    )

    events.notify('tick', { v: 1 })
    await Promise.resolve()
    await Promise.resolve()

    expect(out1.getWrites().join('')).toContain('"name":"tick"')
    expect(out2.getWrites().join('')).not.toContain('"name":"tick"')
  })

  it('sends heartbeats and stops them when the last client disconnects', () => {
    vi.useFakeTimers()
    const router = new Router()
    new EventsServer(router)
    const out = createRes()

    router.handleHttp(createReq('events-connect'), out.res)

    vi.advanceTimersByTime(HEARTBEAT_INTERVAL_MS + 1000)
    expect(out.getWrites().some(w => w.includes('"type":"heartbeat"'))).toBe(true)

    out.triggerClose()
    const countAfterClose = out.getWrites().length

    vi.advanceTimersByTime(HEARTBEAT_INTERVAL_MS * 3)
    expect(out.getWrites().length).toBe(countAfterClose)
  })

  it('cleans up subscriptions when session closes', async () => {
    vi.useFakeTimers()
    const router = new Router()
    const events = new EventsServer(router)
    const out = createRes()

    router.handleHttp(createReq('events-connect'), out.res)
    const sessionId = getSessionId(out)

    router.handleHttp(
      createReq('events-subscribe', sessionId, '{"name":"tick"}\n\n'),
      createRes().res,
    )

    out.triggerClose()

    events.notify('tick', { v: 99 })
    await Promise.resolve()
    await Promise.resolve()

    // no new writes after close
    expect(out.getWrites().some(w => w.includes('"v":99'))).toBe(false)
  })

  it('replaces the old connection when the same session reconnects', () => {
    vi.useFakeTimers()
    const router = new Router()
    new EventsServer(router)

    const out1 = createRes()
    router.handleHttp(createReq('events-connect'), out1.res)
    const sessionId = getSessionId(out1)

    // same session reconnects
    const out2 = createRes()
    router.handleHttp(createReq('events-connect', sessionId), out2.res)

    expect(out1.res.isClosed()).toBe(true)
    expect(out2.getStatus()).toBe(200)
  })
})
