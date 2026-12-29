import { BaseClient, type ServerFrame } from './base.ts'
import type { Bridge } from './types.ts'

const MAX_TOPICS = 100

/** The hub's side of a client: its subscriptions, and how to reach it. */
interface Connection {
  readonly topics: Set<string>
  deliver(frame: ServerFrame): void
}

/**
 * A bridge without a server, for tests and stories: clients of the same hub get each other's messages, as clients of
 * a real bridge do.
 */
export class MemoryHub {
  private readonly connections = new Set<Connection>()
  private readonly lastSeq = new Map<string, number>()

  createClient(): Bridge {
    const client: MemoryClient = new MemoryClient(
      (frame) => this.handle(connection, frame),
      () => this.connections.delete(connection),
    )
    const connection = {
      topics: new Set<string>(),
      deliver: (frame: ServerFrame) => client.deliver(frame),
    }
    this.connections.add(connection)
    return client
  }

  /** What the bridge does with a frame. */
  private handle(sender: Connection, text: string): void {
    const { op, topic, data, echo } = JSON.parse(text)
    const refuse = (message: string) => sender.deliver({ op: 'error', message })
    if (op === 'publish' && data === undefined) return refuse('Malformed message')
    if (topic.trim() === '' || topic.length > 256) return refuse('Invalid topic')
    if (op === 'subscribe') {
      if (sender.topics.size >= MAX_TOPICS) return refuse('Too many topics')
      sender.topics.add(topic)
    } else if (op === 'unsubscribe') {
      sender.topics.delete(topic)
    } else {
      const seq = (this.lastSeq.get(topic) ?? 0) + 1
      this.lastSeq.set(topic, seq)
      const message = JSON.stringify({ op: 'message', topic, seq, data })
      for (const connection of this.connections) {
        if (!connection.topics.has(topic) || (connection === sender && echo === false)) continue
        queueMicrotask(() => connection.deliver(JSON.parse(message)))
      }
    }
  }
}

class MemoryClient extends BaseClient {
  constructor(
    private readonly transmit: (frame: string) => void,
    private readonly leave: () => void,
  ) {
    super('open')
  }

  close(): void {
    this.leave()
    this.setStatus('closed')
  }

  deliver(frame: ServerFrame): void {
    if (this.status === 'open') this.receive(frame)
  }

  protected send(frame: string): boolean {
    if (this.status !== 'open') return false
    this.transmit(frame)
    return true
  }
}
