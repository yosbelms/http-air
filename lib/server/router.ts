export interface ServerReq {
  getHeader(key: string): string
  getUrl(): string
  getMethod(): string
  getBody(): string
  getRaw(): unknown
}

export interface ServerRes {
  write(content: string): boolean
  isClosed(): boolean
  writeHead(status: number, headers: Record<string, string>): void
  flushHeaders(): void
  onClose(callback: Function): void
  end(): void
  destroy(): void
  getRaw(): unknown
}

export interface HttpHandler {
  handleHttp(req: ServerReq, res: ServerRes): void
}

export class Router implements HttpHandler {
  private actionHandlers: Record<string, (req: ServerReq, res: ServerRes) => void> = {}

  setHandler(action: string, handler: (req: ServerReq, res: ServerRes) => void) {
    this.actionHandlers[action] = handler
  }

  handleHttp(req: ServerReq, res: ServerRes) {
    const action = new URL(req.getUrl(), 'http://localhost').searchParams.get('action') ?? ''
    if (Object.prototype.hasOwnProperty.call(this.actionHandlers, action)) {
      this.actionHandlers[action](req, res)
    } else {
      res.writeHead(400, {})
      res.end()
    }
  }
}
