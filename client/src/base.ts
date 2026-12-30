import { Callbacks } from './callbacks.ts'
import { type ClientFrame, isName, type ServerFrame, TOO_MUCH_STATE } from './protocol.ts'
import { ClientRoom, type RoomClient, toMember } from './room.ts'
import type {
  Bridge,
  ConnectionStatus,
  MessageHandler,
  PublishOptions,
  Room,
  StateRefusal,
} from './types.ts'

/** Messages kept while disconnected. Beyond that the oldest are dropped. */
const MAX_KEPT = 100

/**
 * What to do with a frame that can't be sent now. `keep` it for the next connection, `drop` it, or `repeat` it: then
 * `connected` or the room does it again by itself.
 */
type Otherwise = 'keep' | 'drop' | 'repeat'

/** What a client of the bridge does, however its frames get there. */
export abstract class BaseClient implements Bridge {
  private readonly handlers = new Map<string, Callbacks<[data: unknown, seq: number]>>()
  private readonly rooms = new Map<string, ClientRoom>()
  private readonly statusListeners = new Callbacks<[ConnectionStatus]>()
  /** What waits for a connection, or for a sign that the one we have works. */
  private queue: { text: string; isKept: boolean }[] = []
  protected constructor(public status: ConnectionStatus) {}

  /** Returns whether there was a connection to send it over. */
  protected abstract transmit(frame: string): boolean
  protected abstract disconnect(): void
  /** Whether nothing can have passed us by in our sleep. */
  protected abstract isAwake(): boolean
  /** Calls `then` when everything that the bridge has for us by now has arrived, unless the connection is lost first. */
  protected abstract catchUp(then: () => void): void
  /** Whether nothing speaks against the connection, as far as we know. */
  protected isTrusted(): boolean {
    return this.isAwake()
  }
  abstract now(): number
  abstract readonly clockError: number

  close(): void {
    // The connection may well work, even if we aren't sure.
    this.sendQueue()
    for (const room of this.rooms.values()) room.leave()
    this.queue = []
    this.disconnect()
    this.setStatus('closed')
  }

  /** The returned function takes back this call, even if the same handler was also given in another. */
  subscribe(topic: string, handler: MessageHandler): () => void {
    if (this.rooms.has(topic)) throw new Error('This topic is joined: use its room')
    const handlers = this.handlers.get(topic) ?? new Callbacks()
    this.handlers.set(topic, handlers)
    const remove = handlers.add(handler)
    if (handlers.size === 1) this.send({ op: 'subscribe', topic })
    return () => {
      if (!remove() || handlers.size > 0) return
      this.handlers.delete(topic)
      this.send({ op: 'unsubscribe', topic })
    }
  }

  publish(topic: string, data: unknown, options: PublishOptions = {}): boolean {
    return this.send(
      { op: 'publish', topic, data, echo: options.echo },
      options.volatile ? 'drop' : 'keep',
    )
  }

  join(topic: string, member: { id: string; info?: unknown }): Room {
    if (this.rooms.has(topic)) throw new Error('This topic is already joined')
    if (this.handlers.has(topic)) throw new Error('This topic is already subscribed to')
    if (!isName(topic)) {
      throw new Error('Invalid topic: it is blank, over 256 characters or no valid text')
    }
    const client: RoomClient = {
      send: (frame) => this.send(frame),
      publish: (...message) => this.publish(...message),
      isAwake: () => this.isAwake(),
      catchUp: (then) => this.catchUp(then),
      forget: () => this.rooms.delete(topic),
    }
    const room = new ClientRoom(topic, toMember(member.id, member.info), client)
    this.rooms.set(topic, room)
    return room
  }

  onStatus(listener: (status: ConnectionStatus) => void): () => void {
    const remove = this.statusListeners.add(listener)
    return () => void remove()
  }

  /**
   * Returns whether the frame was sent now. On a connection that may be dead, a message waits until we know. What comes
   * after it waits too, to stay in order, except for what we would rather `drop`.
   */
  private send(frame: ClientFrame, otherwise: Otherwise = 'repeat'): boolean {
    if (this.status === 'closed') return false
    // JSON right away: the caller may change the data before it is delivered.
    const text = JSON.stringify(frame)
    const isKept = otherwise === 'keep'
    const hasToWait =
      this.status === 'open' &&
      otherwise !== 'drop' &&
      (this.queue.length > 0 || (isKept && !this.isTrusted()))
    if (!hasToWait && this.transmit(text)) return true
    if (hasToWait || isKept) this.queue.push({ text, isKept })
    if (this.status !== 'open' && this.queue.length > MAX_KEPT) this.queue.shift()
    return false
  }

  /** There is a connection, the first or a new one. */
  protected connected(): void {
    for (const topic of this.handlers.keys()) this.send({ op: 'subscribe', topic })
    for (const room of this.rooms.values()) room.join()
    this.sendQueue()
    this.setStatus('open')
  }

  /** Sends what waits, as far as there is a connection. */
  protected sendQueue(): void {
    while (this.queue[0] && this.transmit(this.queue[0].text)) this.queue.shift()
  }

  protected disconnected(): void {
    this.queue = this.queue.filter(({ isKept }) => isKept).slice(-MAX_KEPT)
    this.setStatus('connecting')
  }

  /** We have slept: others may have come and gone. Until `awake`, `isAwake()` is false. */
  protected asleep(): void {
    for (const room of this.rooms.values()) room.asleep()
  }

  /** What happened in our sleep has arrived. */
  protected awake(): void {
    for (const room of this.rooms.values()) room.awake()
  }

  /** The bridge has refused something that may have been a state. It doesn't say what. */
  protected refusedState(reason: StateRefusal): void {
    for (const room of this.rooms.values()) room.giveUpSent(reason)
  }

  protected receive(frame: ServerFrame): void {
    if (frame.op === 'error') {
      if (frame.message === TOO_MUCH_STATE) {
        // A bridge from before 1.2.0 doesn't say which topic it was.
        if (frame.topic === undefined) this.refusedState('full')
        else this.rooms.get(frame.topic)?.giveUpFirst('full')
      }
      return this.warn(frame.message)
    }
    if (!('topic' in frame)) return
    const room = this.rooms.get(frame.topic)
    if (room) return room.receive(frame)
    if (frame.op !== 'message') return
    const isOver = () => this.status === 'closed'
    this.handlers.get(frame.topic)?.call([frame.data, frame.seq], isOver)
  }

  private setStatus(status: ConnectionStatus): void {
    if (this.status === status) return
    this.status = status
    if (status === 'connecting') {
      for (const room of this.rooms.values()) room.disconnected()
    }
    this.statusListeners.call([status], () => this.status !== status)
  }

  protected warn(message: string): void {
    console.warn(`[event-bridge] ${message}`)
  }
}
