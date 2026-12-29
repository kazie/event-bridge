import { afterEach, beforeAll, beforeEach, describe, expect, it, vi } from 'vitest'
import { BridgeClient, type ConnectionStatus } from '../src/index.ts'
import { opened, settled, TestBridge, uniqueTopic } from './bridge.ts'

// These stop and start a bridge of their own, so they can't use one at `BRIDGE_URL`.
describe.skipIf(process.env.BRIDGE_URL)('reconnecting', () => {
  let bridge: TestBridge
  let client: BridgeClient

  beforeAll(async () => {
    // Compiles the bridge if needed, outside the tests' own time limit.
    const first = await TestBridge.create()
    await first.start()
    await first.stop()
  }, 120_000)

  beforeEach(async () => {
    vi.spyOn(Math, 'random').mockReturnValue(0)
    bridge = await TestBridge.create()
  })
  afterEach(async () => {
    client.close()
    vi.restoreAllMocks()
    vi.unstubAllGlobals()
    await bridge.stop()
  })

  it('subscribes again after a restart, then sends what was kept', async () => {
    await bridge.start()
    client = new BridgeClient(bridge.url)
    const statuses: ConnectionStatus[] = [client.status]
    client.onStatus((status) => statuses.push(status))
    const topic = uniqueTopic()
    const handler = vi.fn()
    client.subscribe(topic, handler)
    await opened(client)
    client.publish(topic, 'before')
    client.publish(topic, 'before')
    await settled(client)

    await bridge.stop()
    await vi.waitFor(() => expect(client.status).toBe('connecting'))
    expect(client.publish(topic, 'kept')).toBe(false)
    expect(client.publish(topic, 'stale', { volatile: true })).toBe(false)
    await bridge.start()
    await opened(client)
    client.publish(topic, 'after')
    await settled(client)

    // The new bridge counts from 1. Getting our own "kept" shows that we had subscribed before it was sent.
    expect(handler.mock.calls).toEqual([
      ['before', 1],
      ['before', 2],
      ['kept', 1],
      ['after', 2],
    ])
    expect(statuses).toEqual(['connecting', 'open', 'connecting', 'open'])
  })

  it('waits for a bridge that is not up yet, keeping the newest 100 messages', async () => {
    client = new BridgeClient(bridge.url)
    const topic = uniqueTopic()
    const received: unknown[] = []
    client.subscribe(topic, (data) => received.push(data))
    for (let i = 0; i < 101; i++) client.publish(topic, i)
    await bridge.start()
    await settled(client)
    expect(received).toEqual(Array.from({ length: 100 }, (_, i) => i + 1))
  })

  it('announces nothing after closed, even when closed by a listener', async () => {
    await bridge.start()
    client = new BridgeClient(bridge.url)
    const statuses: ConnectionStatus[] = []
    client.onStatus(() => client.close())
    client.onStatus((status) => statuses.push(status))
    await vi.waitFor(() => expect(client.status).toBe('closed'))
    expect(statuses).toEqual(['closed'])
  })

  it('says why the bridge hung up, and comes back', async () => {
    const warn = vi.spyOn(console, 'warn').mockImplementation(() => {})
    await bridge.start()
    client = new BridgeClient(bridge.url)
    await opened(client)
    client.publish(uniqueTopic(), 'x'.repeat(1024 * 1024))
    // The bridge can't read past the large message, so it takes a second to hang up.
    await vi.waitFor(() => expect(client.status).toBe('connecting'), 3000)
    await settled(client)
    expect(warn.mock.calls).toEqual([
      ['[event-bridge] connection closed: message too large (1009)'],
    ])
  })

  it('stays closed when closed while disconnected', async () => {
    client = new BridgeClient(bridge.url)
    client.close()
    await bridge.start()
    await new Promise((resolve) => setTimeout(resolve, 1000))
    expect(client.status).toBe('closed')
  })

  it.each(['online', 'visibilitychange'])('retries at once on %s', async (event) => {
    // Longer than this test may take: it only passes by not waiting.
    vi.spyOn(Math, 'random').mockReturnValue(1000)
    const page = Object.assign(new EventTarget(), { visibilityState: 'hidden' })
    vi.stubGlobal('window', page)
    vi.stubGlobal('document', page)
    await bridge.start()
    client = new BridgeClient(bridge.url)
    await opened(client)
    await bridge.stop()
    await vi.waitFor(() => expect(client.status).toBe('connecting'))
    await bridge.start()

    page.dispatchEvent(new Event(event))
    await new Promise((resolve) => setTimeout(resolve, 200))
    expect(client.status).toBe('connecting')

    page.visibilityState = 'visible'
    page.dispatchEvent(new Event(event))
    await opened(client)
    await settled(client)
  })
})
