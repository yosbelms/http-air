const MAX_BATCH_SIZE = 1000

export interface BatchOptions<T> {
  /** If provided, duplicate keys are ignored while items are queued */
  key?: (item: T) => string
}

/** Generic batch accumulator. Collects items and auto-flushes on next tick or at max size. */
export class Batch<T> {
  private items: T[] = []
  private keySet = new Set<string>()
  private scheduleTimeout?: any
  private key?: (item: T) => string

  constructor(private onFlush: (items: T[]) => void, options: BatchOptions<T> = {}) {
    this.key = options.key
  }

  add(item: T) {
    if (this.key) {
      const k = this.key(item)
      if (this.keySet.has(k)) return
      this.keySet.add(k)
    }
    this.items.push(item)
    if (this.items.length >= MAX_BATCH_SIZE) {
      this.flush()
    } else if (this.scheduleTimeout === void 0) {
      this.scheduleTimeout = setTimeout(() => this.flush(), 0)
    }
  }

  flush() {
    clearTimeout(this.scheduleTimeout)
    this.scheduleTimeout = void 0
    if (this.items.length === 0) return
    const items = this.items
    this.items = []
    this.keySet.clear()
    this.onFlush(items)
  }
}
