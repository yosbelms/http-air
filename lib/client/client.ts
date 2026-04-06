import { DELIMITER } from '../shared/stream-constants'
import { RpcClient, RpcClientConfig, SwrResult } from './rpc'
import { EventsClient } from './events'

export interface ClientConfig {
  /** Endpoint URL. Defaults to current page location */
  url?: string
  /** Fetch implementation. Defaults to globalThis.fetch */
  fetch?: typeof globalThis.fetch
  /** Base RequestInit merged into every request */
  init?: RequestInit
}

/** Resolve url and fetch from config */
export function resolveConfig(config: ClientConfig) {
  return {
    url: config.url ?? (globalThis as any)?.location?.href ?? 'http://localhost/',
    fetchFn: (config.fetch ?? globalThis.fetch).bind(globalThis),
  }
}

/** Serialize items to \n\n-delimited JSON */
export function toNdjson<T>(items: T[]): string {
  return items.map(i => JSON.stringify(i)).join(DELIMITER) + DELIMITER
}

export class Client {
  private rpc: RpcClient
  private events: EventsClient

  constructor(config: RpcClientConfig = {}) {
    this.rpc = new RpcClient(config)
    this.events = new EventsClient(config)
  }

  callRpc(method: string, params: any[]): Promise<any> {
    return this.rpc.call(method, params)
  }

  callRpcSwr(method: string, params: any[], ttl: number): SwrResult {
    return this.rpc.callSwr(method, params, ttl)
  }

  subscribeEvent(eventName: string | string[], handler: (data: any) => void) {
    return this.events.subscribe(eventName, handler)
  }

  unsubscribeEvent(eventName: string | string[], handler: (data: any) => void) {
    this.events.unsubscribe(eventName, handler)
  }

  disconnect() {
    this.events.disconnect()
  }
}

/** Read a response body as text chunks */
export async function readResponseBody(
  response: Response,
  onChunk: (chunk: string) => void,
  onDone: () => void,
) {
  const reader = response.body!.pipeThrough(new TextDecoderStream()).getReader()
  try {
    while (true) {
      const { value, done } = await reader.read()
      if (done) { onDone(); return }
      onChunk(value)
    }
  } catch {
    onDone()
  }
}
