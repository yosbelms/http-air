import { Hono } from 'hono'
import { describe, expect, it } from 'vitest'
import { honoHandler } from '../lib/server/adapters/hono'
import { Server } from '../lib/server/server'
import { createParser } from '../lib/shared/json-stream'
import { ResponseMessage } from '../lib/shared/message'
import { DELIMITER, SERVER_ID_KEY, SESSION_ID_KEY } from '../lib/shared/stream-constants'

function createApp(server: Server) {
  const app = new Hono()
  app.post('/api', honoHandler(server))
  return app
}

function parseRpcResponse(body: string): ResponseMessage[] {
  const messages: ResponseMessage[] = []
  const parser = createParser<ResponseMessage>({
    delimiter: DELIMITER,
    onData: data => messages.push(data),
  })
  parser.write(body)
  parser.close()
  return messages
}

async function readChunkWithTimeout(response: Response, timeoutMs = 1000): Promise<string> {
  const reader = response.body?.pipeThrough(new TextDecoderStream()).getReader()
  if (!reader) return ''

  return Promise.race([
    (async () => {
      const { value, done } = await reader.read()
      if (done || !value) return ''
      return value
    })(),
    new Promise<string>((_resolve, reject) => {
      setTimeout(() => reject(new Error(`Timed out after ${timeoutMs}ms`)), timeoutMs)
    }),
  ])
}

describe('honoHandler', () => {
  it('handles rpc requests through a real Hono app', async () => {
    const server = new Server()
    server.handleRpc(async ({ method, params }) => {
      if (method === 'sum') return Number(params[0]) + Number(params[1])
      throw new Error(`Unknown method: ${method}`)
    })

    const app = createApp(server)
    const res = await app.request('http://localhost/api?action=rpc', {
      method: 'POST',
      body: '{"index":0,"method":"sum","params":[2,3]}\n\n',
    })

    expect(res.status).toBe(207)
    const messages = parseRpcResponse(await res.text())
    expect(messages).toEqual([{ index: 0, result: 5 }])
  })

  it('returns 400 for unknown action through the adapter', async () => {
    const app = createApp(new Server())
    const res = await app.request('http://localhost/api?action=missing', { method: 'POST' })
    expect(res.status).toBe(400)
  })

  it('streams subscribed events through connect endpoint', async () => {
    const server = new Server()
    const app = createApp(server)

    const connectRes = await app.request('http://localhost/api?action=events-connect', {
      method: 'POST',
      headers: {
        [SESSION_ID_KEY]: '',
        [SERVER_ID_KEY]: '',
      },
    })

    expect(connectRes.status).toBe(200)
    const sessionId = connectRes.headers.get(SESSION_ID_KEY) ?? ''
    expect(sessionId.length).toBeGreaterThan(0)

    const subscribeRes = await app.request('http://localhost/api?action=events-subscribe', {
      method: 'POST',
      headers: {
        [SESSION_ID_KEY]: sessionId,
      },
      body: '{"name":"price-update"}\n\n',
    })
    expect(subscribeRes.status).toBe(200)

    server.notifyEvent('price-update', { symbol: 'BTC', price: 70000 })

    const chunk = await readChunkWithTimeout(connectRes)
    expect(chunk).toContain('"type":"event"')
    expect(chunk).toContain('"name":"price-update"')
    expect(chunk).toContain('"symbol":"BTC"')
  })
})
