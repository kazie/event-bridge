import ReconnectingWebSocket from 'partysocket/ws'
import { BaseClient } from './base.ts'

export type * from './types.ts'

/** Messages kept while disconnected. Beyond that the oldest are dropped. */
const MAX_QUEUED = 100

/** A connection to the bridge that comes back by itself, with its subscriptions. */
export class BridgeClient extends BaseClient {
  private socket: ReconnectingWebSocket
  private queue: string[] = []
  private readonly closing = new AbortController()

  constructor(private readonly url: string) {
    super('connecting')
    this.socket = this.connect()
    if (typeof document !== 'undefined') {
      const { signal } = this.closing
      window.addEventListener('online', this.retryNow, { signal })
      document.addEventListener('visibilitychange', this.retryNow, { signal })
    }
  }

  close(): void {
    this.closing.abort()
    this.queue = []
    // It would announce a lost connection.
    this.socket.onclose = null
    this.socket.close()
    this.setStatus('closed')
  }

  private connect(): ReconnectingWebSocket {
    const socket = new ReconnectingWebSocket(this.url, undefined, {
      // Random, so that a restarted bridge doesn't get everyone back in the same instant.
      minReconnectionDelay: 500 + Math.random() * 1000,
      maxReconnectionDelay: 10_000,
      connectionTimeout: 10_000,
      // Its own queue goes out before `onopen`, so before we have subscribed again.
      maxEnqueuedMessages: 0,
    })
    socket.onopen = () => {
      this.subscribeAgain()
      for (const frame of this.queue) this.send(frame)
      this.queue = []
      this.setStatus('open')
    }
    socket.onclose = ({ code, reason }) => {
      // The bridge always gives one, networks never do.
      if (reason) this.warn(`connection closed: ${reason} (${code})`)
      this.setStatus('connecting')
    }
    socket.onmessage = (event) => this.receive(JSON.parse(event.data))
    return socket
  }

  /** Skips the rest of the wait for the next attempt, once the network or the tab is back. */
  private readonly retryNow = () => {
    if (document.visibilityState === 'hidden' || this.socket.readyState !== WebSocket.CLOSED) return
    // `socket.reconnect()` would still sit out the wait.
    this.socket.close()
    this.socket = this.connect()
  }

  protected send(frame: string, keep = false): boolean {
    if (this.status === 'closed') return false
    if (this.socket.send(frame)) return true
    if (keep) {
      this.queue.push(frame)
      if (this.queue.length > MAX_QUEUED) this.queue.shift()
    }
    return false
  }
}
