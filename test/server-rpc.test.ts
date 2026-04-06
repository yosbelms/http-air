import { describe, expect, it } from 'vitest'
import { createParser } from '../lib/shared/json-stream'
import { RequestMessage, ResponseMessage } from '../lib/shared/message'
import { DELIMITER } from '../lib/shared/stream-constants'
import { Router, ServerReq, ServerRes } from '../lib/server/router'
import { RpcServer } from '../lib/server/rpc'

function createReq(body: string): ServerReq {
  return {
    getHeader: () => '',
    getUrl: () => '/api?action=rpc',
    getMethod: () => 'POST',
    getBody: () => body,
    getRaw: () => null,
  }
}

function createRes() {
  let status: number | undefined
  let headers: Record<string, string> | undefined
  let ended = false
  const writes: string[] = []
  let resolveEnd: () => void = () => {}
  const endPromise = new Promise<void>(resolve => {
    resolveEnd = resolve
  })

  const res: ServerRes = {
    write: (content: string) => {
      writes.push(content)
      return true
    },
    isClosed: () => false,
    writeHead: (code: number, h: Record<string, string>) => {
      status = code
      headers = h
    },
    flushHeaders: () => {},
    onClose: () => {},
    end: () => {
      ended = true
      resolveEnd()
    },
    destroy: () => {},
    getRaw: () => null,
  }

  return {
    res,
    endPromise,
    getStatus: () => status,
    getHeaders: () => headers,
    getWrites: () => writes,
    isEnded: () => ended,
  }
}

function parseMessages(text: string): ResponseMessage[] {
  const messages: ResponseMessage[] = []
  const parser = createParser<ResponseMessage>({
    delimiter: DELIMITER,
    onData: msg => messages.push(msg),
  })
  parser.write(text)
  parser.close()
  return messages
}

describe('RpcServer', () => {
  it('returns 501 when handler is not set', async () => {
    const router = new Router()
    new RpcServer(router)
    const out = createRes()

    router.handleHttp(createReq(''), out.res)
    await out.endPromise

    expect(out.getStatus()).toBe(501)
    expect(out.isEnded()).toBe(true)
  })

  it('streams batched results and serializes handler errors', async () => {
    const router = new Router()
    const rpc = new RpcServer(router)

    rpc.handle(async ({ method, params }: RequestMessage) => {
      if (method === 'add') return params[0] + params[1]
      if (method === 'slow') {
        await new Promise(resolve => setTimeout(resolve, 10))
        return 'done'
      }
      throw new TypeError('boom')
    })

    const body =
      '{"index":0,"method":"add","params":[1,2]}\n\n' +
      '{"index":1,"method":"fail","params":[]}\n\n' +
      '{"index":2,"method":"slow","params":[]}\n\n'

    const out = createRes()
    router.handleHttp(createReq(body), out.res)
    await out.endPromise

    expect(out.getStatus()).toBe(207)
    expect(out.getHeaders()).toMatchObject({
      'Content-Type': 'text/plain;charset=utf-8',
      'Transfer-Encoding': 'chunked',
    })
    expect(out.isEnded()).toBe(true)

    const messages = parseMessages(out.getWrites().join(''))
    expect(messages).toHaveLength(3)

    const byIndex = new Map(messages.map(msg => [msg.index, msg]))
    expect(byIndex.get(0)).toMatchObject({ result: 3 })
    expect(byIndex.get(1)).toMatchObject({
      error: { name: 'TypeError', message: 'boom' },
    })
    expect(byIndex.get(2)).toMatchObject({ result: 'done' })
  })
})
