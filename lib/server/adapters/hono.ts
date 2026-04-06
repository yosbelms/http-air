import { Context } from 'hono'
import { HttpHandler } from '../server'

export const honoHandler = (server: HttpHandler) => {
  return async (c: Context) => {
    const body = await c.req.text()
    const { readable, writable } = new TransformStream<Uint8Array>()
    const writer = writable.getWriter()
    const encoder = new TextEncoder()
    const headers = new Headers()
    let statusCode = 200

    // Do not await — server sets status/headers synchronously before its first
    // internal await, so they are ready when we return the Response below
    server.handleHttp(
      {
        getHeader: (key) => c.req.header(key) ?? '',
        getUrl: () => c.req.url,
        getMethod: () => c.req.method,
        getBody: () => body,
        getRaw: () => c.req,
      },
      {
        write: (content) => { writer.write(encoder.encode(content)); return true },
        isClosed: () => false,
        writeHead: (status, hdrs) => {
          statusCode = status
          Object.entries(hdrs).forEach(([k, v]) => headers.set(k, v))
        },
        flushHeaders: () => {},
        onClose: () => {},
        end: () => writer.close(),
        destroy: () => writer.abort(),
        getRaw: () => c,
      }
    )

    return new Response(readable, { status: statusCode, headers })
  }
}
