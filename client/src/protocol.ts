import type { Member } from './types.ts'

// What goes over the wire, and the bridge's limits: the README of the bridge has the details.

export type ClientFrame =
  | { op: 'subscribe' | 'unsubscribe'; topic: string }
  | { op: 'join'; topic: string; id: string; info: unknown }
  | { op: 'publish'; topic: string; data: unknown; echo?: boolean; state?: boolean }
  | { op: 'ping' }

/** What the bridge says about a topic, all but `message` only to the members of its room. */
export type TopicFrame =
  | { op: 'message'; topic: string; seq: number; data: unknown; state?: boolean }
  | { op: 'room'; topic: string; state: unknown; members: Member[] }
  | { op: 'member'; topic: string; id: string; info: unknown }
  | { op: 'left'; topic: string; id: string }

export type ServerFrame =
  TopicFrame | { op: 'pong'; time: number } | { op: 'error'; message: string; topic?: string }

/** Topics on one connection. */
export const MAX_TOPICS = 100

/** A member's info, as JSON. */
export const MAX_INFO_BYTES = 1024

/** The bridge's error for a state it has no room for. It also names the topic. */
export const TOO_MUCH_STATE = 'Too much state'

/** For topics, and the ids of members. Half an emoji, which `slice` can leave, isn't valid text. */
export const isName = (name: string) =>
  name.trim() !== '' && name.length <= 256 && !/\p{Surrogate}/u.test(name)
