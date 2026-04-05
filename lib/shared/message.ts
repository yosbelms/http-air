/* RPC message protocol */
export interface RequestMessage {
  index: number
  method: string
  params: any[]
}

export interface ResponseMessage {
  index: number
  result?: any
  error?: {
    name: string
    message: string
  }
}
