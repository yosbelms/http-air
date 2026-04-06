import { IncomingMessage, ServerResponse } from 'http'
import { HttpHandler } from '../server'

export const microHandler = (server: HttpHandler) => {
  const { text } = require('micro')

  return async (req: IncomingMessage, res: ServerResponse) => {
    const body = await text(req)

    server.handleHttp(
      {
        getHeader: (key) => String(req.headers[key] ?? ''),
        getUrl: () => req.url ?? '',
        getMethod: () => req.method ?? '',
        getBody: () => body,
        getRaw: () => req,
      },
      {
        write: (content) => res.write(content),
        isClosed: () => res.writableEnded,
        writeHead: (status, headers) => res.writeHead(status, headers),
        flushHeaders: () => res.flushHeaders(),
        onClose: (cb) => { res.setMaxListeners(0); res.on('close', cb as any) },
        end: () => res.end(),
        destroy: () => res.destroy(),
        getRaw: () => res,
      }
    )
  }
}
