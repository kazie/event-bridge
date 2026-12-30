import { mkdtemp, rm } from 'node:fs/promises'
import { tmpdir } from 'node:os'
import { join } from 'node:path'
import { afterAll, afterEach, beforeAll, beforeEach, describe, expect, it, vi } from 'vitest'
import { type Bridge, BridgeClient } from '../src/index.ts'
import { MemoryHub } from '../src/memory.ts'
import { entered, settled, TestBridge, uniqueTopic } from './bridge.ts'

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

  const lost = (client: Bridge) =>
    vi.waitFor(() => expect(client.status).toBe('connecting'), { timeout: 3000 })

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
