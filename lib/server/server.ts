import { HttpHandler, Router, ServerReq, ServerRes } from './router'
import { RpcHandler, RpcServer } from './rpc'
import { EventsConnectHandler, EventsServer } from './events'

export { ServerReq, ServerRes, HttpHandler, Router }

export class Server implements HttpHandler {
  private router: Router
  private rpcServer: RpcServer
  private eventsServer: EventsServer

  constructor() {
    this.router = new Router()
    this.rpcServer = new RpcServer(this.router)
    this.eventsServer = new EventsServer(this.router)
  }

  handleRpc(handler: RpcHandler) {
    this.rpcServer.handle(handler)
  }

  handleEventsConnect(handler: EventsConnectHandler) {
    this.eventsServer.handleEventsConnect(handler)
  }

  notifyEvent(eventName: string, data: any) {
    this.eventsServer.notify(eventName, data)
  }

  handleHttp(req: ServerReq, res: ServerRes) {
    this.router.handleHttp(req, res)
  }
}
