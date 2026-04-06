import { IncomingMessage, ServerResponse } from 'http'
import { HttpHandler } from '../server'

export const nextHandler = (server: HttpHandler) => {
  return (req: IncomingMessage, res: ServerResponse) => {
    server.handleHttp(
      {
        getHeader: (key) => String(req.headers[key] ?? ''),
        getUrl: () => req.url ?? '',
        getMethod: () => req.method ?? '',
        getBody: () => (req as any).body ?? '',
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
