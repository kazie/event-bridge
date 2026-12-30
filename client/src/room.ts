import { Absence } from './absence.ts'
import { Callbacks } from './callbacks.ts'
import { type ClientFrame, isName, MAX_INFO_BYTES, type TopicFrame } from './protocol.ts'
import type { Member, MessageHandler, PublishOptions, Room, StateRefusal } from './types.ts'

/** What a room needs of its client. `send` and `publish` return whether it was sent now. */
export interface RoomClient {
  send(frame: ClientFrame): boolean
  publish(topic: string, data: unknown, options?: PublishOptions): boolean
  isAwake(): boolean
  catchUp(then: () => void): void
  forget(): void
}

/**
 * Checked here already: the bridge refuses the whole `join` if something is wrong, so after the next lost connection
 * we would no longer be in the room.
 */
export function toMember(id: string, info: unknown): Member {
  if (!isName(id))
    throw new Error('Invalid member: its id is blank, over 256 characters or no valid text')
  // JSON right away: the caller may change it before we join again.
  const json = JSON.stringify(info ?? null)
  if (new TextEncoder().encode(json).length > MAX_INFO_BYTES) {
    throw new Error('Invalid member: its info is over 1 KiB')
  }
  return { id, info: JSON.parse(json) }
}

const NOBODY: ReadonlySet<string> = new Set()

const same = (one: unknown, other: unknown) => JSON.stringify(one) === JSON.stringify(other)

export class ClientRoom implements Room {
  state: unknown = null
  members: readonly Member[] = []
  /** The bridge has told us how the room is, on this connection. */
  private hasEntered = false
  private hasLeft = false
  private readonly messageHandlers = new Callbacks<[data: unknown, seq: number]>()
  private readonly changeListeners = new Callbacks<[]>()
  private readonly refusedListeners = new Callbacks<[StateRefusal]>()
  private readonly absence = new Absence(
    () => this.ready,
    (then) => this.client.catchUp(then),
    () => this.changed(),
  )
  /** The state the bridge last told us, as JSON: `state` itself may be changed by those who read it. */
  private confirmed = 'null'
  /** The states we have sent that haven't come back yet, as JSON. */
  private sent: string[] = []
  /** The newest state set while not ready, as JSON. */
  private waiting?: string

  constructor(
    readonly topic: string,
    private me: Member,
    private readonly client: RoomClient,
  ) {
    this.join()
  }

  /** Asked for whenever it is read: a game's timers may run before anything else has noticed that we slept. */
  get ready(): boolean {
    return this.hasEntered && this.client.isAwake()
  }

  get pending(): boolean {
    return this.waiting !== undefined || this.sent.length > 0
  }

  get gone(): ReadonlySet<string> {
    return this.ready ? this.absence.gone : NOBODY
  }

  /** Needs no queue: while disconnected this does nothing, and the client calls it again once it is back. */
  join(): void {
    if (!this.hasLeft) this.client.send({ op: 'join', topic: this.topic, ...this.me })
  }

  leave(): void {
    if (this.hasLeft) return
    this.hasLeft = true
    this.hasEntered = false
    this.absence.update([])
    this.client.send({ op: 'unsubscribe', topic: this.topic })
    this.client.forget()
  }

  setState(state: unknown): void {
    const data = state ?? null
    // JSON right away: the caller may change it before it is sent.
    this.waiting = this.ready ? undefined : JSON.stringify(data)
    if (this.ready) this.sendState(data)
  }

  private sendState(data: unknown): void {
    this.sent.push(JSON.stringify(data))
    this.client.send({ op: 'publish', topic: this.topic, data, state: true })
  }

  /** Sends the newest state set while not ready, unless the room has that one. */
  private sendWaiting(): void {
    const newest = this.waiting
    this.waiting = undefined
    if (newest !== undefined && newest !== this.confirmed) this.sendState(JSON.parse(newest))
  }

  setInfo(info: unknown): void {
    this.me = toMember(this.me.id, info)
    this.join()
  }

  send(data: unknown, options?: PublishOptions): boolean {
    return !this.hasLeft && this.client.publish(this.topic, data, options)
  }

  onMessage(handler: MessageHandler): () => void {
    const remove = this.messageHandlers.add(handler)
    return () => void remove()
  }

  onChange(listener: () => void): () => void {
    const remove = this.changeListeners.add(listener)
    return () => void remove()
  }

  onStateRefused(listener: (reason: StateRefusal) => void): () => void {
    const remove = this.refusedListeners.add(listener)
    return () => void remove()
  }

  expect(ids: Iterable<string>, patience: number): void {
    this.absence.expect(ids, patience)
    this.absence.update(this.members)
  }

  /** The connection is lost: what we know may be old by now. */
  disconnected(): void {
    if (!this.hasEntered) return
    this.hasEntered = false
    this.changed()
  }

  /** We aren't `ready` until `awake`, but hear what happened meanwhile. */
  asleep(): void {
    if (this.hasEntered) this.changed()
  }

  awake(): void {
    if (!this.hasEntered) return
    this.sendWaiting()
    this.changed()
  }

  /**
   * The bridge has refused one of them. Sent again, one that is too large would cost us every new connection too, and
   * any could replace what others have set by then.
   */
  giveUpSent(reason: StateRefusal): void {
    if (this.sent.length === 0) return
    this.sent = []
    this.refusedListeners.call([reason], () => this.hasLeft)
  }

  /** The bridge has refused the first of them: those before it have come back already. */
  giveUpFirst(reason: StateRefusal): void {
    if (this.sent.shift() !== undefined) this.refusedListeners.call([reason], () => this.hasLeft)
  }

  receive(frame: TopicFrame): void {
    if (frame.op === 'room') return this.enter(frame.state, frame.members)
    // From before we left and joined again.
    if (!this.hasEntered) return
    if (frame.op === 'message') {
      if (!frame.state) {
        return this.messageHandlers.call([frame.data, frame.seq], () => this.hasLeft)
      }
      const before = this.confirmed
      this.state = frame.data
      this.confirmed = JSON.stringify(frame.data)
      // Ours have arrived up to this one, if it is one of them.
      const arrived = this.sent.indexOf(this.confirmed) + 1
      this.sent.splice(0, arrived)
      // Set in place of a state that is no longer there.
      if (arrived === 0 && this.confirmed !== before) this.waiting = undefined
    } else if (frame.op === 'member') {
      const { id, info } = frame
      const known = this.members.find((member) => member.id === id)
      if (known && same(known.info, info)) return
      this.members = known
        ? this.members.map((member) => (member === known ? { id, info } : member))
        : [...this.members, { id, info }]
    } else {
      this.members = this.members.filter((member) => member.id !== frame.id)
    }
    this.changed()
  }

  /** How things are, the first time or after a lost connection. */
  private enter(state: unknown, members: Member[]): void {
    const json = JSON.stringify(state)
    // Some of what we sent may have arrived before the connection was lost.
    const onlyOurs = json === this.confirmed || this.sent.includes(json)
    this.state = state
    this.confirmed = json
    this.members = members
    // If we had, the first was the answer to a join from before we left and joined again. Then what we have sent since is
    // still on its way.
    if (!this.hasEntered) {
      this.hasEntered = true
      this.waiting = onlyOurs ? (this.waiting ?? this.sent.at(-1)) : undefined
      this.sent = []
      // This may be how things were before we slept. Then `awake` does it.
      if (this.ready) this.sendWaiting()
    }
    this.changed()
  }

  private changed(): void {
    this.absence.update(this.members)
    const { ready } = this
    this.changeListeners.call([], () => this.hasLeft || this.ready !== ready)
  }
}
