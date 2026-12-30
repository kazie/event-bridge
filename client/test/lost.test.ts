import { afterAll, beforeAll, describe, expect, it, type onTestFinished, vi } from 'vitest'
import { type Bridge, BridgeClient } from '../src/index.ts'
import { MemoryHub } from '../src/memory.ts'
import { entered, lost, settled, TestBridge, TestNetwork, uniqueTopic } from './bridge.ts'

// When one client alone loses its connection, on both. It has a file of its own because it is slow.

interface Line {
  createClient(isOnLine: boolean): Bridge
  goDown(client: Bridge): void
  goUp(client: Bridge): void
}

describe.skipIf(process.env.BRIDGE_URL)('one lost connection', () => {
  // Compiles the bridge if needed, outside the test's own time limit.
  beforeAll(async () => {
    vi.spyOn(Math, 'random').mockReturnValue(0)
    const first = await TestBridge.create()
    await first.start()
    await first.stop()
  }, 120_000)
  afterAll(() => void vi.restoreAllMocks())

  const lines: [string, (cleanUp: typeof onTestFinished) => Promise<Line>][] = [
    [
      'BridgeClient',
      async (cleanUp) => {
        const bridge = await TestBridge.create()
        await bridge.start()
        cleanUp(() => bridge.stop())
        const network = await TestNetwork.create(bridge)
        cleanUp(() => network.close())
        return {
          createClient: (isOnLine) => new BridgeClient(isOnLine ? network.url : bridge.url),
          goDown: () => network.goDown(),
          goUp: () => network.goUp(),
        }
      },
    ],
    [
      'MemoryHub',
      async () => {
        const hub = new MemoryHub()
        return {
          createClient: () => hub.createClient(),
          goDown: (client) => hub.disconnect(client),
          goUp: (client) => hub.reconnect(client),
        }
      },
    ],
  ]

  it.concurrent.for(lines)(
    'is seen by the others 5 seconds later, unless it is back: %s',
    { timeout: 30_000 },
    async ([, createLine], { onTestFinished }) => {
      const line = await createLine(onTestFinished)
      const [client, other] = [line.createClient(true), line.createClient(false)]
      onTestFinished(() => (client.close(), other.close()))
      const topic = uniqueTopic()
      const others = other.join(topic, { id: 'other' })
      await entered(others)
      const room = client.join(topic, { id: 'one' })
      await entered(room)
      await settled(other)
      const members: number[] = []
      others.onChange(() => members.push(others.members.length))
      const messages: unknown[] = []
      others.onMessage((data) => messages.push(data))

      line.goDown(client)
      await lost(client)
      expect([room.ready, other.status, room.send('kept')]).toEqual([false, 'open', false])
      others.send('missed')
      others.setState('missed too')
      room.onMessage((data) => data === 'missed' && expect.unreachable())
      line.goUp(client)
      await vi.waitFor(() => expect(room.ready).toBe(true), { timeout: 4000 })
      expect(room.state).toBe('missed too')
      await settled(client)
      await settled(other)
      expect(messages).toEqual(['missed', 'kept'])

      const lostAt = performance.now()
      line.goDown(client)
      await vi.waitFor(() => expect(others.members.length).toBe(1), { timeout: 8000 })
      expect(performance.now() - lostAt).toBeGreaterThan(4900)
      line.goUp(client)
      await vi.waitFor(() => expect(others.members.length).toBe(2), { timeout: 15_000 })
      // Nobody saw the first time. The one in front is for the state.
      expect(members).toEqual([2, 1, 2])
    },
  )
})
