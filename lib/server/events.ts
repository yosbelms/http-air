import { randomBytes } from 'crypto'
import { createParser } from '../shared/json-stream'
import { DELIMITER, HEARTBEAT_INTERVAL_MS, HEARTBEAT_TYPE, SERVER_ID_KEY, SESSION_ID_KEY, SESSION_ID_PREFIX } from '../shared/stream-constants'
import { Router, ServerReq, ServerRes } from './router'

export type EventsConnectHandler = (req: ServerReq, res: ServerRes) => Promise<void> | void

export class EventsServer {
  public readonly serverId = randomBytes(16).toString('base64url')

  private connectHandler: EventsConnectHandler | undefined
  private responsesMap = new Map<string, ServerRes>()
  private messageQueueMap = new Map<string, any[]>()
  private drainingSet = new Set<string>()
  private listenersMap = new Map<string, Set<string>>()
  private heartbeatInterval: ReturnType<typeof setInterval> | undefined

  constructor(server: Router) {
    server.setHandler('events-connect', this.handleConnect.bind(this))
    server.setHandler('events-subscribe', this.handleSubscribe.bind(this))
    server.setHandler('events-unsubscribe', this.handleUnsubscribe.bind(this))
  }

  handleEventsConnect(handler: EventsConnectHandler) {
    this.connectHandler = handler
  }

  notify(eventName: string, data: any) {
    const sessions = this.listenersMap.get(eventName) ?? []
    sessions.forEach(sessionId => this.push(sessionId, { type: 'event', name: eventName, data }))
  }

  private push(sessionId: string, data: any) {
    if (!this.messageQueueMap.has(sessionId)) {
      this.messageQueueMap.set(sessionId, [])
    }
    this.messageQueueMap.get(sessionId)!.push(data)
    this.drain(sessionId)
  }

  private async drain(sessionId: string) {
    if (this.drainingSet.has(sessionId)) return
    this.drainingSet.add(sessionId)
    try {
      const res = this.responsesMap.get(sessionId)
      const queue = this.messageQueueMap.get(sessionId)
      if (res && queue) {
        while (queue.length) {
          const data = queue[0]
          if (!res.isClosed() && res.write(JSON.stringify(data) + DELIMITER)) {
            queue.shift()
            await Promise.resolve(void 0)
          } else {
            break
          }
        }
      }
    } finally {
      this.drainingSet.delete(sessionId)
    }
    // re-drain if items were pushed while we were draining
    if (this.messageQueueMap.get(sessionId)?.length) this.drain(sessionId)
  }

  private subscribe(eventName: string, sessionId: string) {
    if (!this.listenersMap.has(eventName)) {
      this.listenersMap.set(eventName, new Set())
    }
    this.listenersMap.get(eventName)!.add(sessionId)
  }

  private unsubscribe(eventName: string, sessionId: string) {
    const set = this.listenersMap.get(eventName)
    if (set) {
      set.delete(sessionId)
      if (set.size === 0) this.listenersMap.delete(eventName)
    }
  }

  private unsubscribeAll(sessionId: string) {
    this.listenersMap.forEach((sessions, eventName) => {
      sessions.delete(sessionId)
      if (sessions.size === 0) this.listenersMap.delete(eventName)
    })
  }

  private parseEventNames(body: string): string[] {
    const names: string[] = []
    const parser = createParser<{ name: string }>({
      delimiter: DELIMITER,
      onData: ({ name }) => { if (name) names.push(name) },
    })
    parser.write(body)
    parser.close()
    return names
  }

  private async handleConnect(req: ServerReq, res: ServerRes) {
    if (this.connectHandler) {
      try {
        await this.connectHandler(req, res)
      } catch {
        res.writeHead(401, {})
        res.end()
        return
      }
    }

    let sessionId = req.getHeader(SESSION_ID_KEY).trim()

    if (!sessionId.startsWith(SESSION_ID_PREFIX)) {
      sessionId = SESSION_ID_PREFIX + randomBytes(60).toString('base64url')
    }

    const oldRes = this.responsesMap.get(sessionId)
    if (oldRes) {
      oldRes.end()
      oldRes.destroy()
    }

    this.responsesMap.set(sessionId, res)
    if (!this.heartbeatInterval) {
      this.heartbeatInterval = setInterval(() => {
        this.responsesMap.forEach((_, sid) => this.push(sid, { type: HEARTBEAT_TYPE, ts: Date.now() }))
      }, HEARTBEAT_INTERVAL_MS)
    }
    res.onClose(() => {
      this.responsesMap.delete(sessionId)
      this.messageQueueMap.delete(sessionId)
      this.unsubscribeAll(sessionId)
      if (this.responsesMap.size === 0) {
        clearInterval(this.heartbeatInterval)
        this.heartbeatInterval = undefined
      }
    })
    res.writeHead(200, {
      [SESSION_ID_KEY]: sessionId,
      [SERVER_ID_KEY]: this.serverId,
      'Cache-Control': 'no-cache, no-transform',
      'Content-Type': 'text/plain; charset=utf-8',
      'Content-Encoding': 'none',
      'Transfer-Encoding': 'chunked',
      'Access-Control-Allow-Origin': '*',
      'Connection': 'keep-alive',
      'X-Accel-Buffering': 'no',
    })
    res.flushHeaders()
    this.drain(sessionId)
  }

  private handleSubscribe(req: ServerReq, res: ServerRes) {
    const sessionId = req.getHeader(SESSION_ID_KEY).trim()
    const eventNames = this.parseEventNames(req.getBody())
    eventNames.forEach(eventName => this.subscribe(eventName, sessionId))
    res.end()
  }

  private handleUnsubscribe(req: ServerReq, res: ServerRes) {
    const sessionId = req.getHeader(SESSION_ID_KEY).trim()
    const eventNames = this.parseEventNames(req.getBody())
    eventNames.forEach(eventName => this.unsubscribe(eventName, sessionId))
    res.end()
  }
}
