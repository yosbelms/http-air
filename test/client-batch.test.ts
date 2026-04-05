import { afterEach, describe, expect, it, vi } from 'vitest'
import { Batch } from '../lib/client/batch'

describe('Batch', () => {
  afterEach(() => {
    vi.useRealTimers()
  })

  it('flushes queued items on next tick', () => {
    vi.useFakeTimers()
    const flushed: number[][] = []
    const batch = new Batch<number>(items => flushed.push(items))

    batch.add(1)
    batch.add(2)
    expect(flushed).toEqual([])

    vi.runAllTimers()
    expect(flushed).toEqual([[1, 2]])
  })

  it('deduplicates queued items when key is provided', () => {
    vi.useFakeTimers()
    const flushed: string[][] = []
    const batch = new Batch<string>(items => flushed.push(items), { key: item => item })

    batch.add('alpha')
    batch.add('alpha')
    batch.add('beta')

    vi.runAllTimers()
    expect(flushed).toEqual([['alpha', 'beta']])
  })

  it('manual flush clears scheduled timer and does not flush twice', () => {
    vi.useFakeTimers()
    const flushed: number[][] = []
    const batch = new Batch<number>(items => flushed.push(items))

    batch.add(1)
    batch.flush()
    vi.runAllTimers()

    expect(flushed).toEqual([[1]])
  })

  it('flushes immediately when max batch size is reached', () => {
    vi.useFakeTimers()
    const flushed: number[][] = []
    const batch = new Batch<number>(items => flushed.push(items))

    for (let i = 0; i < 1000; i += 1) batch.add(i)

    expect(flushed).toHaveLength(1)
    expect(flushed[0]).toHaveLength(1000)

    vi.runAllTimers()
    expect(flushed).toHaveLength(1)
  })
})
