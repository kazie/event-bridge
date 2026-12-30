import ReconnectingWebSocket from 'partysocket/ws'
import { BaseClient } from './base.ts'
import { Clock, deviceTime } from './clock.ts'
import type { ServerFrame } from './protocol.ts'

export type * from './types.ts'

/** How often to ask the bridge for a sign of life, and for the time. The bridge also takes it as one of ours. */
const PING_PERIOD = 15_000

/** Not having run for this long means that the page or the device slept. */
const SLEEP = 20_000

/** The same for a hidden page, whose timers browsers run as rarely as once a minute. */
const HIDDEN_SLEEP = 75_000

/** How long to wait for the answer to a ping before giving up on the connection. */
const ANSWER_TIMEOUT = 20_000

/** The most it can become. */
const MAX_ANSWER_TIMEOUT = 160_000

/** The same after waking up, when the connection may well be dead and someone is looking at the page. */
const WAKE_UP_TIMEOUT = 5_000

/** The bridge's close code for a message over its size limit. */
const TOO_LARGE = 1009

/** Pings right after connecting, one after the other: the fastest answer tells the time best. */
const FIRST_PINGS = 5

/** A connection to the bridge that comes back by itself, with its subscriptions and rooms. */
export class BridgeClient extends BaseClient {
  private socket: ReconnectingWebSocket
  private readonly clock = new Clock()
  /** The pings that haven't been answered yet, with what to do then. The answers come in the same order. */
  private pings: { askedAt: number; then?: () => void; isAfterWaking: boolean }[] = []
  private pingsToGo = 0
  private pingTimer?: ReturnType<typeof setInterval>
  private answerTimer?: ReturnType<typeof setTimeout>
  /**
   * Doubled each time it was too short: a large state can hold up the answers on a slow connection, and is sent again on
   * the next.
   */
  private answerTimeout = ANSWER_TIMEOUT
  /** When we last ran, as far as we have noted it. */
  private ranAt = 0
  /**
   * Since we slept, until the bridge has answered a ping from after that: how many answers to earlier ones may still
   * come first. Counted, because the device's clock may be set just then.
   */
  private staleAnswers?: number
  private readonly closing = new AbortController()

  constructor(private readonly url: string) {
    super('connecting')
    this.socket = this.connect()
    if (typeof document !== 'undefined') {
      const { signal } = this.closing
      window.addEventListener('online', this.wakeUp, { signal })
      document.addEventListener('visibilitychange', this.wakeUp, { signal })
      document.addEventListener('visibilitychange', this.hide, { signal })
      window.addEventListener('pagehide', this.hide, { signal })
    }
  }

  now(): number {
    return this.clock.now()
  }

  get clockError(): number {
    return this.clock.error
  }

  protected disconnect(): void {
    this.closing.abort()
    this.drop(this.socket)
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
      this.staleAnswers = undefined
      this.ranAt = deviceTime()
      this.pingsToGo = FIRST_PINGS
      // Before the rooms are joined: their timers need the clock.
      this.ping()
      this.pingTimer = setInterval(() => this.noticeSleep() || this.ping(), PING_PERIOD)
      this.connected()
    }
    socket.onclose = ({ code, reason }) => {
      this.stopPinging()
      // The bridge always gives one, networks never do.
      if (reason) this.warn(`connection closed: ${reason} (${code})`)
      if (code === TOO_LARGE) this.refusedState('too large')
      this.disconnected()
    }
    socket.onmessage = (event) => {
      this.noticeSleep()
      // Whatever it is, the connection is alive.
      this.stopWaiting()
      const frame: ServerFrame = JSON.parse(event.data)
      if (frame.op === 'pong') this.answered(frame.time)
      else this.receive(frame)
      // Or it was: this may be from before we slept, or the network changed.
      if (!this.isTrusted()) this.waitForAnswer(WAKE_UP_TIMEOUT)
    }
    return socket
  }

  /** Lets go of a socket, which has nothing to say to us any more. */
  private drop(socket: ReconnectingWebSocket): void {
    this.stopPinging()
    socket.onopen = socket.onclose = socket.onmessage = null
    socket.close()
  }

  /** At once: `socket.reconnect()` would sit out the wait for the next attempt. */
  private reconnect(): void {
    this.drop(this.socket)
    this.socket = this.connect()
    this.disconnected()
  }

  /** Hidden or left, we may not run again, so what still waits goes now. */
  private readonly hide = (event: Event) => {
    if (event.type === 'pagehide' || document.visibilityState === 'hidden') this.sendQueue()
  }

  /** The network or the tab is back. */
  private readonly wakeUp = () => {
    if (document.visibilityState === 'hidden') return
    if (this.socket.readyState === WebSocket.CLOSED) this.reconnect()
    // However short it was, the connection may have died.
    else if (!this.noticeSleep()) this.askAfterWaking()
  }

  /**
   * After sleep, others may have come and gone, and the connection may be dead, which nobody tells us. So we aren't awake
   * until the bridge has answered. Asked whenever a room's `ready` is, which may be the first thing to run.
   */
  protected isAwake(): boolean {
    const isHidden = typeof document !== 'undefined' && document.visibilityState === 'hidden'
    const now = deviceTime()
    if (now - this.ranAt > (isHidden ? HIDDEN_SLEEP : SLEEP)) {
      this.ranAt = now
      this.staleAnswers = this.pings.length
      // Later, because it calls the game's listeners.
      queueMicrotask(() => {
        if (this.staleAnswers === undefined) return
        this.askAfterWaking()
        this.asleep()
      })
    }
    return this.staleAnswers === undefined
  }

  /** To be called whenever we get to run. */
  private noticeSleep(): boolean {
    const isAwake = this.isAwake()
    this.ranAt = deviceTime()
    return !isAwake
  }

  private askAfterWaking(): void {
    this.stopWaiting()
    this.ping(WAKE_UP_TIMEOUT, undefined, true)
  }

  /** Not from when we come back until the bridge has answered, however short it was. */
  protected override isTrusted(): boolean {
    return this.isAwake() && !this.pings.some((ping) => ping.isAfterWaking)
  }

  protected catchUp(then: () => void): void {
    this.ping(this.answerTimeout, then)
  }

  private ping(timeout = this.answerTimeout, then?: () => void, isAfterWaking = false): void {
    if (!this.transmit('{"op":"ping","regular":true}')) return
    this.pings.push({ askedAt: deviceTime(), then, isAfterWaking })
    this.pingsToGo--
    this.waitForAnswer(timeout)
  }

  private waitForAnswer(timeout: number): void {
    this.answerTimer ??= setTimeout(() => {
      this.warn('the connection has gone silent, trying a new one')
      this.answerTimeout = Math.min(this.answerTimeout * 2, MAX_ANSWER_TIMEOUT)
      this.reconnect()
    }, timeout)
  }

  private answered(time: number): void {
    const ping = this.pings.shift()
    if (!ping) return
    this.clock.measure(ping.askedAt, time)
    if (this.pingsToGo > 0) this.ping()
    // By the time of a regular ping, what was sent first has come through.
    else if (this.pingsToGo < 0) this.answerTimeout = ANSWER_TIMEOUT
    const isAwakeNow = this.staleAnswers !== undefined && this.staleAnswers-- <= 0
    if (isAwakeNow) this.staleAnswers = undefined
    if (this.isTrusted()) this.sendQueue()
    if (isAwakeNow) this.awake()
    ping.then?.()
  }

  private stopPinging(): void {
    clearInterval(this.pingTimer)
    this.stopWaiting()
    this.pings = []
    this.staleAnswers = undefined
  }

  private stopWaiting(): void {
    clearTimeout(this.answerTimer)
    this.answerTimer = undefined
  }

  protected transmit(frame: string): boolean {
    return this.socket.send(frame)
  }
}
