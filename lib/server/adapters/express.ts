import { HttpHandler } from '../server'

export const expressHandler = (server: HttpHandler) => {
  const express = require('express')
  const text = express.text({ type: '*/*' })

  return (req: any, res: any, next: Function) => {
    text(req, res, () => {
      server.handleHttp(
        {
          getHeader: (key) => req.get(key) ?? '',
          getUrl: () => req.url,
          getMethod: () => req.method,
          getBody: () => req.body,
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
      next()
    })
  }
}
