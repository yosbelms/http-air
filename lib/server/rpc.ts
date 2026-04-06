import { createParser, createStringifier } from '../shared/json-stream'
import { RequestMessage, ResponseMessage } from '../shared/message'
import { DELIMITER } from '../shared/stream-constants'
import { Router, ServerReq, ServerRes } from './router'

export type RpcHandler = (request: RequestMessage, req: ServerReq, res: ServerRes) => Promise<any>

export class RpcServer {
  private handler: RpcHandler | undefined

  constructor(server: Router) {
    server.setHandler('rpc', this.handleRequest.bind(this))
  }

  handle(handler: RpcHandler) {
    this.handler = handler
  }

  private async handleRequest(req: ServerReq, res: ServerRes) {
    if (!this.handler) {
      res.writeHead(501, {})
      res.end()
      return
    }
    const handler = this.handler
    let headersWritten = false
    try {
      res.writeHead(207, {
        'Content-Type': 'text/plain;charset=utf-8',
        'Transfer-Encoding': 'chunked',
      })
      headersWritten = true

      const requests = req.getBody()
      const resultPromises: Promise<any>[] = []
      const stringifier = createStringifier<ResponseMessage>({ delimiter: DELIMITER, onData: data => res.write(data) })
      const parser = createParser<RequestMessage>({
        delimiter: DELIMITER,
        onData: ({ index, method, params }) => {
          const p = handler({ index, method, params }, req, res)
            .then(result => stringifier.write({ index, result }))
            .catch((err: any = {}) => stringifier.write({ index, error: { name: err.name, message: err.message } }))
          resultPromises.push(p)
        },
      })

      parser.write(requests)
      parser.close()
      await Promise.allSettled(resultPromises)
    } catch (err) {
      if (!headersWritten) {
        res.writeHead(500, {})
        res.write((err as Error).stack ?? String(err))
      }
    } finally {
      res.end()
    }
  }
}
