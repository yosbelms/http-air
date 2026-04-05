import pDefer, { DeferredPromise } from 'p-defer'
import { createParser } from '../shared/json-stream'
import { RequestMessage, ResponseMessage } from '../shared/message'
import { DELIMITER } from '../shared/stream-constants'
import { Batch } from './batch'
import { ClientConfig, readResponseBody, resolveConfig, toNdjson } from './client'

export interface RpcClientConfig extends ClientConfig {
  /** Group calls made in the same tick into one HTTP request. Default: true */
  batch?: boolean
  /** Remove duplicated requests within a batch. Default: true */
  deduplicate?: boolean
  /** Called on each response message (result or error) */
  onResponse?: (resp: ResponseMessage) => void
}

const noop = () => {}

type RequestItem = { method: string; params: any[]; deferred: DeferredPromise<any> }
type SwrCacheEntry = { value: any; fetchedAt: number }
export type SwrResult = [stale: Promise<any>, fresh: Promise<any>, cancel: () => void]

export class RpcClient {
  private url: string
  private fetchFn: typeof globalThis.fetch
  private onResponse: (resp: ResponseMessage) => void
  private deduplicate: boolean
  private batch: boolean
  private batcher: Batch<RequestItem>
  private swrCache = new Map<string, SwrCacheEntry>()

  constructor(config: RpcClientConfig = {}) {
    const { url, fetchFn } = resolveConfig(config)
    this.url = url
    this.fetchFn = fetchFn
    this.onResponse = config.onResponse ?? noop
    this.deduplicate = config.deduplicate ?? true
    this.batch = config.batch ?? true
    this.batcher = new Batch<RequestItem>(items => this.send(items))
  }

  call(method: string, params: any[]): Promise<any> {
    const dp = pDefer<any>()
    this.batcher.add({ method, params, deferred: dp })
    if (!this.batch) this.batcher.flush()
    return dp.promise
  }

  callSwr(method: string, params: any[], ttl: number): SwrResult {
    const key = method + JSON.stringify(params)
    const cached = this.swrCache.get(key)
    let cancelled = false
    const cancel = () => { cancelled = true }

    const revalidate = (): Promise<any> =>
      this.call(method, params).then(value => {
        if (!cancelled) this.swrCache.set(key, { value, fetchedAt: Date.now() })
        return value
      })

    if (!cached) {
      const fresh = revalidate()
      return [fresh, fresh, cancel]
    }

    const stale = Promise.resolve(cached.value)
    if (Date.now() - cached.fetchedAt < ttl) {
      return [stale, stale, cancel]
    }

    return [stale, revalidate(), cancel]
  }

  private send(items: RequestItem[]) {
    const requests: RequestMessage[] = []
    const deferredGroups: DeferredPromise<any>[][] = []

    if (this.deduplicate) {
      const requestIndexMap = new Map<string, number>()
      items.forEach(({ method, params, deferred }) => {
        const key = method + JSON.stringify(params)
        const requestIndex = requestIndexMap.get(key)
        if (requestIndex !== void 0) {
          deferredGroups[requestIndex].push(deferred)
          return
        }

        const index = requests.length
        requestIndexMap.set(key, index)
        requests.push({ index, method, params })
        deferredGroups.push([deferred])
      })
    } else {
      items.forEach(({ method, params, deferred }, index) => {
        requests.push({ index, method, params })
        deferredGroups.push([deferred])
      })
    }

    const payload = toNdjson(requests)

    const parser = createParser<ResponseMessage>({
      delimiter: DELIMITER,
      onData: resp => {
        const deferreds = deferredGroups[resp.index]
        if (!deferreds) return
        this.onResponse(resp)
        if (resp.error === void 0) {
          deferreds.forEach(dp => dp.resolve(resp.result))
        } else {
          const err = new Error(resp.error.message)
          err.name = resp.error.name
          deferreds.forEach(dp => dp.reject(err))
        }
      },
      onError: (err, str) => console.error(`parse error: ${str}`, err),
    })

    this.fetchFn(this.url + '?action=rpc', {
      method: 'POST',
      headers: {
        'Content-Type': 'text/plain;charset=utf-8',
      },
      body: payload,
    }).then(response => {
      if (response.status === 207) {
        readResponseBody(response, parser.write, parser.close)
      } else {
        deferredGroups.flat().forEach(d => d.reject(new Error(`rpc: unexpected status ${response.status}`)))
      }
    }).catch(err => {
      deferredGroups.flat().forEach(d => d.reject(err))
    })
  }
}
