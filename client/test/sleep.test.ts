import { afterEach, beforeEach, describe, expect, it, vi } from 'vitest'
import { Absence } from '../src/absence.ts'
import { BridgeClient } from '../src/index.ts'
import type { ServerFrame } from '../src/protocol.ts'
import { stubPage } from './bridge.ts'

// What depends on the exact order of things, which a real connection leaves to chance.

/** A connection on which the test plays the bridge. */
class ScriptedSocket extends EventTarget {
  static latest: ScriptedSocket
  readyState = 0
  readonly sent: any[] = []

  constructor() {
    super()
    ScriptedSocket.latest = this
  }

  open(): void {
    this.readyState = 1
    this.dispatchEvent(new Event('open'))
  }

  send(text: string): void {
    this.sent.push(JSON.parse(text))
  }

  close(): void {
    this.readyState = 3
  }

  deliver(frame: ServerFrame): void {
    this.dispatchEvent(new MessageEvent('message', { data: JSON.stringify(frame) }))
  }

  get states(): unknown[] {
    return this.sent.filter((frame) => frame.state).map((frame) => frame.data)
  }
}

const pong = { op: 'pong', time: 1 } as const
const state = (data: unknown) => ({ op: 'message', topic: 't', seq: 1, data, state: true }) as const
const enter = (state: unknown): ServerFrame => ({ op: 'room', topic: 't', state, members: [] })

describe('a page that slept', () => {
  let page: ReturnType<typeof stubPage>
  let client: BridgeClient
  let socket: ScriptedSocket

  beforeEach(async () => {
    vi.useFakeTimers()
    vi.spyOn(console, 'warn').mockImplementation(() => {})
    page = stubPage('visible')
    vi.stubGlobal('WebSocket', Object.assign(ScriptedSocket, { OPEN: 1, CLOSED: 3 }))
    client = new BridgeClient('ws://bridge')
    await connected()
  })
  afterEach(() => {
    client.close()
    vi.useRealTimers()
    vi.unstubAllGlobals()
    vi.restoreAllMocks()
  })

  async function connected(): Promise<void> {
    await vi.advanceTimersByTimeAsync(2000)
    socket = ScriptedSocket.latest
    socket.open()
    // The pings right after connecting, one after the other.
    for (let i = 0; i < 5; i++) socket.deliver(pong)
  }

  /** The clock goes on, and nothing else does. */
  const sleep = (ms: number) => vi.setSystemTime(Date.now() + ms)
  /** What the page runs next has run. */
  const settle = () => vi.advanceTimersByTimeAsync(0)

  function join(state: unknown = 'old') {
    const room = client.join('t', { id: 'one' })
    socket.deliver(enter(state))
    return room
  }

  it('is not woken by an answer from before the sleep', async () => {
    const room = join()
    vi.advanceTimersByTime(15_000)
    expect(room.ready).toBe(true)
    sleep(60_000)
    socket.deliver(pong)
    expect(room.ready).toBe(false)
    await settle()
    socket.deliver(state('new'))
    expect([room.ready, room.state]).toEqual([false, 'new'])
    socket.deliver(pong)
    expect(room.ready).toBe(true)
  })

  it('asks as soon as someone wants to know, and stays asleep until then', async () => {
    const room = join()
    const onChange = vi.fn()
    room.onChange(onChange)
    sleep(30_000)
    expect(room.ready).toBe(false)
    expect(onChange).not.toHaveBeenCalled()
    room.setState('ours')
    // A hidden page may not run for as long as that.
    page.visibilityState = 'hidden'
    expect(room.ready).toBe(false)
    await settle()
    expect(onChange).toHaveBeenCalledOnce()
    expect(socket.sent.at(-1)).toEqual({ op: 'ping', regular: true })
    expect(socket.states).toEqual([])
    socket.deliver(pong)
    expect([room.ready, socket.states]).toEqual([true, ['ours']])
  })

  it('asks before it says that someone is gone, however short the sleep', async () => {
    const room = join()
    const gone: string[][] = []
    room.onChange(() => gone.push([...room.gone]))
    room.expect(['ada', 'bob'], 29_000)
    await vi.advanceTimersByTimeAsync(28_000)
    page.visibilityState = 'hidden'
    // Too short to tell from a page that is only hidden, but the wait is overdue.
    sleep(50_000)
    await vi.advanceTimersByTimeAsync(1000)
    expect(gone).toEqual([])
    socket.deliver({ op: 'member', topic: 't', id: 'ada', info: null })
    expect(gone).toEqual([[]])
    // To the ping of 15 seconds before, and to ours.
    socket.deliver(pong)
    expect(room.gone.size).toBe(0)
    socket.deliver(pong)
    expect(gone).toEqual([[], ['bob']])
  })

  it('gives up on the connection 5 seconds after the last message', async () => {
    join()
    sleep(60_000)
    socket.deliver(state(1))
    await settle()
    vi.advanceTimersByTime(4000)
    socket.deliver(state(2))
    vi.advanceTimersByTime(4000)
    expect(client.status).toBe('open')
    vi.advanceTimersByTime(1000)
    expect(client.status).toBe('connecting')
  })

  it('is awake even if the clock was set back meanwhile', async () => {
    const room = join()
    sleep(60_000)
    expect(room.ready).toBe(false)
    sleep(-3_600_000)
    await settle()
    socket.deliver(pong)
    expect(room.ready).toBe(true)
  })

  it('is awake after connecting anew', async () => {
    const room = join()
    socket.dispatchEvent(new Event('close'))
    await vi.advanceTimersByTimeAsync(1000)
    sleep(60_000)
    page.dispatchEvent(new Event('online'))
    await settle()
    sleep(-3_600_000)
    await connected()
    socket.deliver(enter('old'))
    expect(room.ready).toBe(true)
  })

  it('does not replace what others set while it slept right after joining', async () => {
    const room = client.join('t', { id: 'one' })
    room.setState('initial')
    sleep(60_000)
    socket.deliver(enter(null))
    await settle()
    expect(socket.states).toEqual([])
    socket.deliver(state('theirs'))
    socket.deliver(pong)
    expect([room.ready, room.state, room.pending]).toEqual([true, 'theirs', false])
    expect(socket.states).toEqual([])
  })

  it('knows which state was refused', () => {
    const room = join()
    const onRefused = vi.fn()
    room.onStateRefused(onRefused)
    for (const state of ['fits', 'too large', 'small']) room.setState(state)
    socket.deliver(state('fits'))
    socket.deliver({ op: 'error', message: 'Too much state', topic: 't' })
    expect([onRefused.mock.calls.length, room.pending]).toEqual([1, true])
    socket.deliver(state('small'))
    expect(room.pending).toBe(false)

    // A bridge from before 1.2.0.
    room.setState('too large')
    socket.deliver({ op: 'error', message: 'Too much state' })
    expect([onRefused.mock.calls, room.pending]).toEqual([[['full'], ['full']], false])
  })
})

describe('waiting for members', () => {
  let isReady: boolean
  const onGone = vi.fn()
  let absence: Absence

  beforeEach(() => {
    vi.useFakeTimers()
    onGone.mockClear()
    isReady = true
    absence = new Absence(
      () => isReady,
      (then) => then(),
      onGone,
    )
  })
  afterEach(() => void vi.useRealTimers())

  const expectIds = (ids: string[], patience: number) => {
    absence.expect(ids, patience)
    absence.update([])
  }

  it('starts over if the time was up while it could not know', () => {
    expectIds(['ada'], 1000)
    isReady = false
    vi.advanceTimersByTime(1000)
    isReady = true
    vi.advanceTimersByTime(999)
    expect(onGone).not.toHaveBeenCalled()
    vi.advanceTimersByTime(1)
    expect([...absence.gone]).toEqual(['ada'])
    expect(onGone).toHaveBeenCalledOnce()
  })

  it('tells once of all who went missing together', () => {
    absence.expect(['ada', 'bob', 'cy', 'dan'], 1000)
    absence.update([{ id: 'dan' }])
    vi.advanceTimersByTime(500)
    absence.update([{ id: 'bob' }])
    vi.advanceTimersByTime(500)
    expect([...absence.gone]).toEqual(['ada', 'cy'])
    vi.advanceTimersByTime(500)
    expect([...absence.gone]).toEqual(['ada', 'cy', 'dan'])
    expect(onGone).toHaveBeenCalledTimes(2)
    absence.update(['ada', 'bob', 'cy', 'dan'].map((id) => ({ id })))
    expect([absence.gone.size, vi.getTimerCount()]).toEqual([0, 0])
  })

  it('takes a new patience for those who are not gone yet', () => {
    expectIds(['ada'], 1000)
    vi.advanceTimersByTime(1000)
    expectIds(['ada', 'bob'], 5000)
    expect([...absence.gone]).toEqual(['ada'])
    vi.advanceTimersByTime(4000)
    expectIds(['ada', 'bob'], 2000)
    vi.advanceTimersByTime(1999)
    expect([...absence.gone]).toEqual(['ada'])
    vi.advanceTimersByTime(1)
    expect([...absence.gone]).toEqual(['ada', 'bob'])
  })

  it('can wait forever', () => {
    expectIds(['ada'], Infinity)
    vi.advanceTimersByTime(24 * 3_600_000)
    expect(absence.gone.size).toBe(0)
  })
})
