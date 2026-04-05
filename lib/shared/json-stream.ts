
const NL_DELIMITER = '\n'
const noop = () => { }

/** create a JSON stream parser */
export const createParser = <T>(options: Partial<{
  /** Stream chunk delimiter \n by default */
  delimiter: string,
  /** Executed on data chunk is successfully parsed */
  onData: (data: T, src: string) => void,
  /** Executed on data chunk fails on parse */
  onError: (error: Error, buf: string) => void,
}>) => {
  const {
    delimiter = NL_DELIMITER,
    onData = noop,
    onError = noop,
  } = options

  let remaining = ''

  const handleChunk = (str: string) => {
    try {
      const data = JSON.parse(str)
      onData(data, str)
    } catch (err) {
      onError(err as Error, str)
    }
  }

  return {
    /** Write JSON chunk to parse */
    write(partial: string) {
      const chunks = String(partial).split(delimiter)
      const lastChunkIdx = chunks.length - 1
      chunks.forEach((chunk, idx) => {
        remaining = remaining + chunk
        if (idx < lastChunkIdx) {
          handleChunk(remaining)
          remaining = ''
        }
      })
    },

    /** Close parser */
    close() {
      if (remaining.trim().length > 0) {
        handleChunk(remaining)
      }
    }
  }
}

/** create a JSON stream stringifier */
export const createStringifier = <T>(options: Partial<{
  /** Stream chunk delimiter \n by default */
  delimiter: string,
  /** Executed on data is successfully stringified */
  onData: (src: string, data: T) => void,
  /** Executed if fails on stringify */
  onError: (error: Error, data: T) => void,
}>) => {
  const {
    delimiter = NL_DELIMITER,
    onData = noop,
    onError = noop,
  } = options

  return {
    /** Write object to stringify */
    write(data: T) {
      try {
        let str = JSON.stringify(data) + delimiter
        onData(str, data)
      } catch (err) {
        onError(err as Error, data)
      }
    },
  }
}
