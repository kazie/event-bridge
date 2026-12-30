import { Callbacks } from './callbacks.ts'
import { type ClientFrame, isName, MAX_INFO_BYTES, type TopicFrame } from './protocol.ts'
import type { Member, MessageHandler, PublishOptions, Room } from './types.ts'

/** What a room needs of its client. `send` and `publish` return whether it was sent now. */
export interface RoomClient {
  send(frame: ClientFrame): boolean
  publish(topic: string, data: unknown, options?: PublishOptions): boolean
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

const same = (one: unknown, other: unknown) => JSON.stringify(one) === JSON.stringify(other)

export class ClientRoom implements Room {
  ready = false
  state: unknown = null
  members: readonly Member[] = []
  private hasLeft = false
  private readonly messageHandlers = new Callbacks<[data: unknown, seq: number]>()
  private readonly changeListeners = new Callbacks<[]>()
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

  /** Needs no queue: while disconnected this does nothing, and the client calls it again once it is back. */
  join(): void {
    if (!this.hasLeft) this.client.send({ op: 'join', topic: this.topic, ...this.me })
  }

  leave(): void {
    if (this.hasLeft) return
    this.hasLeft = true
    this.ready = false
    this.client.send({ op: 'unsubscribe', topic: this.topic })
    this.client.forget()
  }

  setState(state: unknown): void {
    const data = state ?? null
    if (this.ready) this.sendState(data)
    // JSON right away: the caller may change it before it is sent.
    else this.waiting = JSON.stringify(data)
  }

  private sendState(data: unknown): void {
    this.sent.push(JSON.stringify(data))
    this.client.send({ op: 'publish', topic: this.topic, data, state: true })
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

  /** The connection is lost: what we know may be old by now. */
  disconnected(): void {
    if (!this.ready) return
    this.ready = false
    this.changed()
  }

  /**
   * The bridge has refused one of them. Sent again, one that is too large would cost us every new connection too, and
   * any could replace what others have set by then.
   */
  giveUpSent(): void {
    this.sent = []
  }

  receive(frame: TopicFrame): void {
    if (frame.op === 'room') return this.enter(frame.state, frame.members)
    // From before we left and joined again.
    if (!this.ready) return
    if (frame.op === 'message') {
      if (!frame.state) {
        return this.messageHandlers.call([frame.data, frame.seq], () => this.hasLeft)
      }
      this.state = frame.data
      this.confirmed = JSON.stringify(frame.data)
      // Ours have arrived up to this one, if it is one of them.
      this.sent.splice(0, this.sent.indexOf(this.confirmed) + 1)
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
    // If we were ready, the first was the answer to a join from before we left and joined again. Then what we have sent
    // since is still on its way.
    if (!this.ready) {
      const newest = this.waiting ?? this.sent.at(-1)
      // Some of what we sent may have arrived before the connection was lost.
      const onlyOurs = json === this.confirmed || this.sent.includes(json)
      this.sent = []
      this.waiting = undefined
      if (onlyOurs && newest !== undefined && newest !== json) this.sendState(JSON.parse(newest))
    }
    this.state = state
    this.confirmed = json
    this.members = members
    this.ready = true
    this.changed()
  }

  private changed(): void {
    const { ready } = this
    this.changeListeners.call([], () => this.hasLeft || this.ready !== ready)
  }
}
