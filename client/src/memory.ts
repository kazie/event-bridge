import { BaseClient } from './base.ts'
import { deviceTime } from './clock.ts'
import {
  type ClientFrame,
  isName,
  MAX_TOPICS,
  type ServerFrame,
  TOO_MUCH_STATE,
} from './protocol.ts'
import type { Bridge, Member } from './types.ts'

type PublishFrame = Extract<ClientFrame, { op: 'publish' }>

/** How long the bridge waits for a member whose connection is lost before it tells the others, in ms. */
const REJOIN_TIME = 5000

/** The hub's side of a connection: its subscriptions, and how to reach the client. */
class Connection {
  readonly topics = new Set<string>()

  constructor(private readonly client: MemoryClient) {}

  send(frame: ServerFrame): void {
    const text = JSON.stringify(frame)
    queueMicrotask(() => this.client.deliver(this, JSON.parse(text)))
  }
}

interface Presence {
  member: Member
  connections: Set<Connection>
}

/**
 * A bridge without a server, for tests and stories: clients of the same hub get each other's messages, as clients of
 * a real bridge do.
 */
export class MemoryHub {
  /** As when the bridge has no space for more states: it refuses them, until this is `false` again. */
  isFull = false
  private isRunning = true
  private readonly clients = new Set<MemoryClient>()
  private readonly connections = new Set<Connection>()
  private readonly lastSeq = new Map<string, number>()
  private readonly states = new Map<string, unknown>()
  private readonly rooms = new Map<string, Presence[]>()

  createClient(): Bridge {
    const client: MemoryClient = new MemoryClient(
      (connection, frame) => this.handle(connection, JSON.parse(frame)),
      (connection) => {
        this.clients.delete(client)
        if (connection) this.connections.delete(connection)
      },
    )
    this.clients.add(client)
    this.connect(client)
    return client
  }

  /** As when the bridge stops: everyone is `connecting` until `start()`. It keeps only the rooms' states. */
  stop(): void {
    this.isRunning = false
    this.connections.clear()
    this.lastSeq.clear()
    this.rooms.clear()
    for (const client of [...this.clients]) {
      // One's listener may have closed another.
      if (this.clients.has(client)) client.lose()
    }
  }

  start(): void {
    if (this.isRunning) return
    this.isRunning = true
    for (const client of [...this.clients]) {
      if (this.clients.has(client)) this.connect(client)
    }
  }

  /**
   * As when this client alone loses its connection: it is `connecting` until `reconnect()`. The others see it leave its
   * rooms 5 seconds later, if it isn't back by then.
   */
  disconnect(client: Bridge): void {
    const known = this.find(client)
    known.isOffline = true
    const connection = known.lose()
    if (!connection) return
    this.connections.delete(connection)
    setTimeout(() => {
      for (const topic of connection.topics) this.leave(topic, connection)
    }, REJOIN_TIME)
  }

  reconnect(client: Bridge): void {
    const known = this.find(client)
    if (!known.isOffline) return
    known.isOffline = false
    this.connect(known)
  }

  /**
   * As when this client's page or device sleeps: its rooms aren't `ready`, and nothing arrives until `wake()`. Its timers
   * still run, as overdue ones do before anything else after sleep.
   */
  sleep(client: Bridge): void {
    this.find(client).sleep()
  }

  /** What has happened meanwhile arrives, and then its rooms are `ready` again: a moment later, as with a real bridge. */
  wake(client: Bridge): void {
    this.find(client).wake()
  }

  private find(client: Bridge): MemoryClient {
    for (const known of this.clients) if (known === client) return known
    throw new Error('This is no client of this hub, or it is closed')
  }

  private connect(client: MemoryClient): void {
    if (!this.isRunning || client.isOffline) return
    const connection = new Connection(client)
    this.connections.add(connection)
    client.connect(connection)
  }

  /** What the bridge does with a frame. */
  private handle(sender: Connection, frame: ClientFrame): void {
    if (frame.op === 'ping') return sender.send({ op: 'pong', time: deviceTime() })
    const { topic } = frame
    const refuse = (message: string) => sender.send({ op: 'error', message })
    if (frame.op === 'publish' && frame.data === undefined) return refuse('Malformed message')
    if (!isName(topic)) return refuse('Invalid topic')
    switch (frame.op) {
      case 'publish':
        if (frame.state && this.isFull && frame.data !== null) {
          return sender.send({ op: 'error', message: TOO_MUCH_STATE, topic })
        }
        return this.publish(frame, frame.echo === false ? sender : null)
      case 'unsubscribe':
        sender.topics.delete(topic)
        return this.leave(topic, sender)
      case 'subscribe':
      case 'join':
        if (!sender.topics.has(topic) && sender.topics.size >= MAX_TOPICS) {
          return refuse('Too many topics')
        }
        sender.topics.add(topic)
        // Its member needs no check: the client has refused to join as one that isn't valid.
        if (frame.op === 'join') this.join(topic, { id: frame.id, info: frame.info }, sender)
    }
  }

  private publish(message: PublishFrame, skip: Connection | null): void {
    const { topic, data, state } = message
    if (state) this.states.set(topic, data)
    const seq = (this.lastSeq.get(topic) ?? 0) + 1
    this.lastSeq.set(topic, seq)
    const frame = { op: 'message', topic, seq, data, ...(state && { state }) } as const
    for (const connection of this.connections) {
      if (connection.topics.has(topic) && connection !== skip) connection.send(frame)
    }
  }

  private join(topic: string, member: Member, connection: Connection): void {
    this.leave(topic, connection, member.id)
    const room = this.rooms.get(topic) ?? []
    this.rooms.set(topic, room)
    const known = room.find((presence) => presence.member.id === member.id)
    const presence = known ?? { member, connections: new Set() }
    const hasChanged = !known || JSON.stringify(known.member.info) !== JSON.stringify(member.info)
    if (!known) room.push(presence)
    presence.member = member
    if (!presence.connections.has(connection)) {
      presence.connections.add(connection)
      const members = room.map((presence) => presence.member)
      connection.send({ op: 'room', topic, state: this.states.get(topic) ?? null, members })
    }
    if (hasChanged) this.tellMembers(topic, { op: 'member', topic, ...member })
  }

  /** Takes the connection from the member it belongs to, unless that is `except`. */
  private leave(topic: string, connection: Connection, except?: string): void {
    const room = this.rooms.get(topic)
    const presence = room?.find((presence) => presence.connections.has(connection))
    if (!room || !presence || presence.member.id === except) return
    presence.connections.delete(connection)
    if (presence.connections.size > 0) return
    room.splice(room.indexOf(presence), 1)
    this.tellMembers(topic, { op: 'left', topic, id: presence.member.id })
  }

  private tellMembers(topic: string, frame: ServerFrame): void {
    for (const { connections } of this.rooms.get(topic) ?? []) {
      for (const connection of connections) connection.send(frame)
    }
  }
}

class MemoryClient extends BaseClient {
  /** `MemoryHub.disconnect` has cut it off. */
  isOffline = false
  private connection?: Connection
  /** Until we are awake again. While we sleep, `missed` is what has arrived since. */
  private nap?: { missed?: ServerFrame[] }
  /** What to do when the pings that we have sent are answered. */
  private pings: (() => void)[] = []
  readonly clockError = 0

  constructor(
    private readonly handle: (connection: Connection, frame: string) => void,
    private readonly forget: (connection?: Connection) => void,
  ) {
    super('connecting')
  }

  now(): number {
    return deviceTime()
  }

  connect(connection: Connection): void {
    this.connection = connection
    this.connected()
  }

  /** Returns the connection that it had. */
  lose(): Connection | undefined {
    const { connection } = this
    this.connection = undefined
    this.nap = undefined
    this.pings = []
    this.disconnected()
    return connection
  }

  sleep(): void {
    if (!this.connection || this.nap?.missed) return
    this.nap = { missed: [] }
    this.asleep()
  }

  wake(): void {
    const { connection, nap } = this
    if (!nap?.missed) return
    const { missed } = nap
    nap.missed = undefined
    // One's listener may have us closed.
    for (const frame of missed) this.deliver(connection, frame)
    // More may be on its way already.
    this.catchUp(() => {
      if (this.nap !== nap) return
      this.nap = undefined
      this.sendQueue()
      this.awake()
    })
  }

  protected isAwake(): boolean {
    return !this.nap
  }

  protected catchUp(then: () => void): void {
    if (this.transmit('{"op":"ping"}')) this.pings.push(then)
  }

  protected override receive(frame: ServerFrame): void {
    if (frame.op === 'pong') this.pings.shift()?.()
    else super.receive(frame)
  }

  protected disconnect(): void {
    this.forget(this.connection)
    this.connection = undefined
    this.nap = undefined
  }

  /** Not what was still on its way over a connection that is gone. */
  deliver(connection: Connection | undefined, frame: ServerFrame): void {
    if (!connection || this.connection !== connection) return
    if (this.nap?.missed) this.nap.missed.push(frame)
    else this.receive(frame)
  }

  protected transmit(frame: string): boolean {
    if (!this.connection) return false
    this.handle(this.connection, frame)
    return true
  }
}
