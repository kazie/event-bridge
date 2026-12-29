import type { Bridge, ConnectionStatus, MessageHandler, PublishOptions } from './types.ts'

export type ServerFrame =
  { op: 'message'; topic: string; seq: number; data: unknown } | { op: 'error'; message: string }

/** What a client of the bridge does, however its frames get there. */
export abstract class BaseClient implements Bridge {
  private readonly handlers = new Map<string, Set<{ callback: MessageHandler }>>()
  private readonly statusListeners = new Set<{ callback: (status: ConnectionStatus) => void }>()

  protected constructor(public status: ConnectionStatus) {}

  /** Returns whether the frame was sent now. If not, `keep` asks to send it later. */
  protected abstract send(frame: string, keep?: boolean): boolean
  abstract close(): void

  /** The returned function takes back this call, even if the same handler was also given in another. */
  subscribe(topic: string, handler: MessageHandler): () => void {
    const entry = { callback: handler }
    const entries = this.handlers.get(topic) ?? new Set()
    this.handlers.set(topic, entries.add(entry))
    if (entries.size === 1) this.tell('subscribe', topic)
    return () => {
      if (!entries.delete(entry) || entries.size > 0) return
      this.handlers.delete(topic)
      this.tell('unsubscribe', topic)
    }
  }

  publish(topic: string, data: unknown, options: PublishOptions = {}): boolean {
    // JSON right away: the caller may change `data` before it is delivered.
    const frame = JSON.stringify({ op: 'publish', topic, data, echo: options.echo })
    return this.send(frame, !options.volatile)
  }

  onStatus(listener: (status: ConnectionStatus) => void): () => void {
    const entry = { callback: listener }
    this.statusListeners.add(entry)
    return () => void this.statusListeners.delete(entry)
  }

  protected subscribeAgain(): void {
    for (const topic of this.handlers.keys()) this.tell('subscribe', topic)
  }

  /** Needs no queue: while disconnected this does nothing, and `subscribeAgain` catches up. */
  private tell(op: 'subscribe' | 'unsubscribe', topic: string): void {
    this.send(JSON.stringify({ op, topic }))
  }

  protected receive(frame: ServerFrame): void {
    if (frame.op === 'error') this.warn(frame.message)
    if (frame.op !== 'message') return
    const entries = this.handlers.get(frame.topic)
    if (entries) this.callEach(entries, (handler) => handler(frame.data, frame.seq))
  }

  protected setStatus(status: ConnectionStatus): void {
    if (this.status === status) return
    this.status = status
    this.callEach(this.statusListeners, (listener) => listener(status))
  }

  protected warn(message: string): void {
    console.warn(`[event-bridge] ${message}`)
  }

  /** Each callback may add or remove others, close the client, or throw. */
  private callEach<T>(entries: Set<{ callback: T }>, call: (callback: T) => void): void {
    const { status } = this
    for (const entry of [...entries]) {
      if (this.status !== status) return
      if (!entries.has(entry)) continue
      try {
        call(entry.callback)
      } catch (error) {
        // Reported as uncaught, but without keeping the others from being called.
        queueMicrotask(() => {
          throw error
        })
      }
    }
  }
}
