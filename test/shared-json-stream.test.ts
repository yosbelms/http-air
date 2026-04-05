import { describe, expect, it, vi } from 'vitest'
import { createParser, createStringifier } from '../lib/shared/json-stream'

describe('createParser', () => {
  it('parses delimited JSON across chunk boundaries', () => {
    const data: Array<{ value: number }> = []
    const parser = createParser<{ value: number }>({
      delimiter: '\n\n',
      onData: chunk => data.push(chunk),
    })

    parser.write('{"value":1}\n\n{"val')
    parser.write('ue":2}\n\n')
    parser.close()

    expect(data).toEqual([{ value: 1 }, { value: 2 }])
  })

  it('parses trailing buffered JSON on close', () => {
    const data: Array<{ value: number }> = []
    const parser = createParser<{ value: number }>({
      onData: chunk => data.push(chunk),
    })

    parser.write('{"value":3}')
    parser.close()

    expect(data).toEqual([{ value: 3 }])
  })

  it('calls onError for malformed JSON chunks', () => {
    const onError = vi.fn()
    const parser = createParser({
      delimiter: '\n\n',
      onError,
    })

    parser.write('{"ok":true}\n\n{broken}\n\n')
    parser.close()

    expect(onError).toHaveBeenCalledTimes(1)
  })
})

describe('createStringifier', () => {
  it('stringifies payloads and appends delimiter', () => {
    const chunks: string[] = []
    const stringifier = createStringifier<{ ok: boolean }>({
      delimiter: '\n\n',
      onData: chunk => chunks.push(chunk),
    })

    stringifier.write({ ok: true })

    expect(chunks).toEqual(['{"ok":true}\n\n'])
  })

  it('calls onError when stringify fails', () => {
    const circular: any = {}
    circular.self = circular

    const onError = vi.fn()
    const stringifier = createStringifier<any>({ onError })
    stringifier.write(circular)

    expect(onError).toHaveBeenCalledTimes(1)
  })
})
