import { mkdtemp, rm } from 'node:fs/promises'
import { tmpdir } from 'node:os'
import { join } from 'node:path'
import { afterAll, afterEach, beforeAll, beforeEach, describe, expect, it, vi } from 'vitest'
import { type Bridge, BridgeClient } from '../src/index.ts'
import { MemoryHub } from '../src/memory.ts'
import { entered, lost, settled, TestBridge, uniqueTopic } from './bridge.ts'

// Rooms when the bridge restarts, on both. These need a bridge of their own, so they can't use one at `BRIDGE_URL`.

interface Setup {
  createClient(): Bridge
  start(): void | Promise<void>
  stop(): void | Promise<void>
}

let folder: string
let real: TestBridge

beforeAll(async () => {
  folder = await mkdtemp(join(tmpdir(), 'event-bridge-'))
  real = await TestBridge.create('--state-file', join(folder, 'state.redb'))
  if (process.env.BRIDGE_URL) return
  // Compiles the bridge if needed, outside the tests' own time limit.
  await real.start()
  await real.stop()
}, 120_000)
afterAll(() => rm(folder, { recursive: true }))

const hub = new MemoryHub()
hub.stop()

describe.skipIf(process.env.BRIDGE_URL).each<[string, Setup]>([
  [
    'BridgeClient',
    {
      createClient: () => new BridgeClient(real.url),
      start: () => real.start(),
      stop: () => real.stop(),
    },
  ],
  ['MemoryHub', hub],
])('%s', (_name, bridge) => {
  const clients: Bridge[] = []
  const createClient = () => {
    const client = bridge.createClient()
    clients.push(client)
    return client
  }

  beforeEach(() => void vi.spyOn(Math, 'random').mockReturnValue(0))
  afterEach(async () => {
    for (const client of clients.splice(0)) client.close()
    await bridge.stop()
    vi.restoreAllMocks()
  })

  it('waits for the bridge, keeps rooms over a restart, and sends what was kept', async () => {
    const topic = uniqueTopic()
    const client = createClient()
    const room = client.join(topic, { id: 'one', info: 1 })
    const seen: unknown[] = []
    room.onChange(() => seen.push([room.ready, room.state, room.members.length]))
    room.onMessage((data, seq) => seen.push([data, seq]))
    room.setState('first')
    expect(room.send('early')).toBe(false)
    expect(client.status).toBe('connecting')
    await bridge.start()
    await settled(client)

    await bridge.stop()
    await lost(client)
    expect(room.send('kept')).toBe(false)
    expect(room.send('stale', { volatile: true })).toBe(false)
    room.setInfo(2)
    await bridge.start()
    await settled(client)
    expect(room.members).toEqual([{ id: 'one', info: 2 }])
    expect(seen).toEqual([
      [true, null, 1],
      ['early', 1],
      [true, 'first', 1],
      [false, 'first', 1],
      [true, 'first', 1],
      // Numbers start over.
      ['kept', 1],
    ])
  })

  it('leaves alone who is closed by another when the connection is lost', async () => {
    await bridge.start()
    const [one, other] = [createClient(), createClient()]
    await settled(one)
    await settled(other)
    one.onStatus(() => other.close())
    await bridge.stop()
    await lost(one)
    expect(other.status).toBe('closed')
  })

  it('has the state from before, and then the newest set meanwhile', async () => {
    const topic = uniqueTopic()
    await bridge.start()
    const client = createClient()
    const room = client.join(topic, { id: 'one' })
    room.setState(1)
    await entered(room)
    await settled(client)

    await bridge.stop()
    await lost(client)
    room.setState(2)
    room.setState(3)
    const seen: unknown[] = []
    room.onChange(() => seen.push(room.state))
    await bridge.start()
    await vi.waitFor(() => expect(room.state).toBe(3), { timeout: 3000 })
    expect(seen).toEqual([1, 3])
  })
})

it('MemoryHub leaves a client disconnected over a restart', async () => {
  const hub = new MemoryHub()
  const client = hub.createClient()
  hub.disconnect(client)
  hub.disconnect(client)
  hub.stop()
  hub.start()
  expect(client.status).toBe('connecting')
  hub.stop()
  hub.reconnect(client)
  expect(client.status).toBe('connecting')
  hub.start()
  expect(client.status).toBe('open')
  client.close()
  expect(() => hub.disconnect(client)).toThrow('no client of this hub')
})

it('MemoryHub has a client sleep, as BridgeClient notices it', async () => {
  const hub = new MemoryHub()
  const [client, other] = [hub.createClient(), hub.createClient()]
  const room = client.join('t', { id: 'one' })
  let others = other.join('t', { id: 'other' })
  await settled(other)
  others.leave()
  await settled(other)
  await settled(client)
  const seen: unknown[] = []
  room.onChange(() => seen.push([room.ready, room.state, room.members.length, room.gone.size]))
  room.onMessage((data) => seen.push(data))
  room.expect(['other'], 50)

  const heard: unknown[] = []
  hub.sleep(client)
  hub.sleep(client)
  // The wait is over, but they may be back, and are.
  await new Promise((resolve) => setTimeout(resolve, 100))
  others = other.join('t', { id: 'other' })
  others.onMessage((data) => heard.push(data))
  others.send('missed')
  expect(room.send('kept', { echo: false })).toBe(false)
  room.setState('ours')
  await settled(other)
  expect(seen).toEqual([[false, null, 1, 0]])
  hub.wake(client)
  hub.wake(client)
  expect(room.pending).toBe(true)
  await settled(client)
  expect(seen.slice(1)).toEqual([
    [false, null, 2, 0],
    'missed',
    [true, null, 2, 0],
    [true, 'ours', 2, 0],
  ])

  expect(heard).toEqual(['missed', 'kept'])

  // All at once: it still hears first what the other did.
  others.setState('theirs')
  hub.sleep(client)
  room.setState('ours again')
  hub.wake(client)
  expect(room.ready).toBe(false)
  hub.sleep(client)
  hub.wake(client)
  await settled(client)
  expect([room.ready, room.state, room.pending]).toEqual([true, 'theirs', false])

  hub.sleep(client)
  hub.stop()
  hub.start()
  await settled(client)
  expect(room.ready).toBe(true)
  client.close()
  expect(() => hub.sleep(client)).toThrow('no client of this hub')
  other.close()
})

it('MemoryHub refuses states while it is full, as the bridge does', async () => {
  const warn = vi.spyOn(console, 'warn').mockImplementation(() => {})
  const hub = new MemoryHub()
  const client = hub.createClient()
  const room = client.join('t', { id: 'one' })
  const other = client.join('other', { id: 'one' })
  await entered(other)
  room.setState(1)
  await settled(client)
  const onRefused = vi.fn()
  room.onStateRefused(onRefused)
  // Its own is accepted, so it has nothing to do with it.
  other.onStateRefused(() => expect.unreachable())
  other.setState(1)
  hub.isFull = true
  room.setState(2)
  await settled(client)
  expect([room.state, room.pending]).toEqual([1, false])
  expect(onRefused.mock.calls).toEqual([['full']])
  expect(warn.mock.calls).toEqual([['[event-bridge] Too much state']])
  room.setState(null)
  hub.isFull = false
  room.setState(3)
  await settled(client)
  expect(room.state).toBe(3)
  expect(onRefused).toHaveBeenCalledOnce()
  client.close()
  warn.mockRestore()
})
