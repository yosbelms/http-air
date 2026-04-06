import pRetry, { AbortError } from 'p-retry'
import { createParser } from '../shared/json-stream'
import { DELIMITER, HEARTBEAT_INTERVAL_MS, HEARTBEAT_TYPE, SERVER_ID_KEY, SESSION_ID_KEY } from '../shared/stream-constants'
import { Batch } from './batch'
import { ClientConfig, readResponseBody, resolveConfig, toNdjson } from './client'

type Fetcher = (params?: Record<string, string>, body?: any) => readonly [Promise<Response>, AbortController]

const supportsSessionStorage = typeof sessionStorage !== 'undefined'
const connectRetries = 10

enum Status {
  Connecting,
  Connected,
  Disconnected,
}

export class EventsClient {
  private fetcher!: Fetcher
  private sessionId: string
  private serverId: string
  private response!: Response
  private abortController!: AbortController
  private status = Status.Disconnected
  private connectionGen = 0
  private listenersMap = new Map<string, ((...args: any[]) => any)[]>()
  private subscribedSet = new Set<string>()
  private subscribeBatch: Batch<string>
  private unsubscribeBatch: Batch<string>

  constructor(config: ClientConfig = {}) {
    this.sessionId = supportsSessionStorage ? sessionStorage.getItem(SESSION_ID_KEY) ?? '' : ''
    this.serverId = supportsSessionStorage ? sessionStorage.getItem(SERVER_ID_KEY) ?? '' : ''
    this.fetcher = this.buildFetcher(config)

    this.subscribeBatch = new Batch<string>(names => {
      const toAdd = names.filter(n => !this.subscribedSet.has(n))
      if (!toAdd.length) return
      const [promise] = this.fetcher({ action: 'events-subscribe' }, toNdjson(toAdd.map(name => ({ name }))))
      promise.then(() => toAdd.forEach(n => this.subscribedSet.add(n)))
    }, { key: name => name })

    this.unsubscribeBatch = new Batch<string>(names => {
      if (!names.length) return
      const [promise] = this.fetcher({ action: 'events-unsubscribe' }, toNdjson(names.map(name => ({ name }))))
      promise.then(() => names.forEach(n => this.subscribedSet.delete(n)))
    }, { key: name => name })
  }

  private buildFetcher(config: ClientConfig): Fetcher {
    const { url, fetchFn } = resolveConfig(config)
    const init: RequestInit = config.init ?? {}
    return (params: Record<string, string> = {}, body?: any) => {
      const p: Record<string, string> = { ...params, _dc: String(Math.random()) }
      const search = Object.keys(p)
        .map(k => `${encodeURIComponent(k)}=${encodeURIComponent(p[k])}`)
        .join('&')
      const ac = new AbortController()
      const promise = fetchFn(url + '?' + search, {
        method: 'POST',
        ...init,
        headers: {
          ...(init.headers as Record<string, string>),
          [SESSION_ID_KEY]: this.sessionId,
          [SERVER_ID_KEY]: this.serverId,
        },
        signal: ac.signal,
        body,
      })
      return [promise, ac] as const
    }
  }

  private async connect() {
    if (this.status !== Status.Disconnected) return
    this.status = Status.Connecting
    const gen = ++this.connectionGen
    return pRetry(() => this.performConnect(gen), {
      retries: connectRetries,
      onFailedAttempt: () => {
        if (this.connectionGen !== gen) throw new AbortError(new Error('cancelled'))
        this.status = Status.Disconnected
      },
    })
  }

  private async performConnect(gen: number) {
    if (this.connectionGen !== gen) return
    if (this.status === Status.Connected) return

    const [pResponse, abortController] = this.fetcher({ action: 'events-connect' })
    this.abortController = abortController
    const response = await pResponse
    if (response.status !== 200) throw new AbortError(new Error(response.statusText))

    this.response = response
    this.sessionId = response.headers.get(SESSION_ID_KEY) ?? ''
    this.serverId = response.headers.get(SERVER_ID_KEY) ?? ''
    if (supportsSessionStorage) {
      sessionStorage.setItem(SESSION_ID_KEY, this.sessionId)
      sessionStorage.setItem(SERVER_ID_KEY, this.serverId)
    }

    this.status = Status.Connected
    this.subscribedSet.clear()
    this.listenersMap.forEach((_, name) => this.subscribeBatch.add(name))
    await this.read(gen)
  }

  private async read(gen: number) {
    const onDone = () => {
      this.status = Status.Disconnected
      // Only reconnect if this session was not deliberately cancelled and
      // there are still active listeners — prevents ghost connections after
      // an explicit disconnect() call.
      if (this.connectionGen === gen && this.listenersMap.size > 0) {
        this.connect().catch(() => {})
      }
    }

    let heartbeatTimer: ReturnType<typeof setTimeout> | null = null
    const resetHeartbeatTimer = () => {
      if (heartbeatTimer !== null) clearTimeout(heartbeatTimer)
      heartbeatTimer = setTimeout(() => {
        if (this.status === Status.Connected) {
          this.abortController.abort()
          onDone()
        }
      }, HEARTBEAT_INTERVAL_MS * 2)
    }

    const parser = createParser({
      delimiter: DELIMITER,
      onData: (data: any) => {
        resetHeartbeatTimer()
        if (data?.type === HEARTBEAT_TYPE) return
        if (data?.type === 'event' && data.name !== void 0 && this.subscribedSet.has(data.name)) {
          this.listenersMap.get(data.name)?.forEach(handler => handler(data))
        }
      },
    })

    resetHeartbeatTimer()

    try {
      await readResponseBody(
        this.response,
        chunk => {
          if (this.abortController.signal.aborted || this.status !== Status.Connected) return
          parser.write(chunk)
        },
        () => {
          if (heartbeatTimer !== null) clearTimeout(heartbeatTimer)
          onDone()
        },
      )
    } catch (e) {
      if (heartbeatTimer !== null) clearTimeout(heartbeatTimer)
      if (e instanceof TypeError) { onDone(); return }
      throw e
    }
  }

  disconnect() {
    this.connectionGen++
    this.status = Status.Disconnected
    this.abortController?.abort()
    this.listenersMap.forEach((_, name) => this.unsubscribeBatch.add(name))
    this.listenersMap.clear()
  }

  subscribe(eventName: string | string[], handler: (data: any) => void) {
    const eventNames = Array.isArray(eventName) ? eventName : [eventName]
    eventNames.forEach(name => {
      if (!this.listenersMap.has(name)) this.listenersMap.set(name, [])
      this.listenersMap.get(name)!.push(handler)
      if (this.status === Status.Connected) this.subscribeBatch.add(name)
    })
    this.connect().catch(() => {})
    return () => eventNames.forEach(name => this.unsubscribe(name, handler))
  }

  unsubscribe(eventName: string | string[], handler: (data: any) => void) {
    const eventNames = Array.isArray(eventName) ? eventName : [eventName]
    eventNames.forEach(name => {
      const listeners = this.listenersMap.get(name)
      if (!listeners) return
      const idx = listeners.findIndex(h => h === handler)
      if (idx !== -1) listeners.splice(idx, 1)
      if (listeners.length === 0) {
        this.listenersMap.delete(name)
        if (this.status === Status.Connected) this.unsubscribeBatch.add(name)
      }
    })
    if (this.listenersMap.size === 0) this.disconnect()
  }
}
