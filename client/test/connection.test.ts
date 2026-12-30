import { afterEach, beforeAll, beforeEach, describe, expect, it, vi } from 'vitest'
import { BridgeClient, type ConnectionStatus } from '../src/index.ts'
import {
  entered,
  setClockForward,
  settled,
  stubPage,
  TestBridge,
  TestNetwork,
  uniqueTopic,
} from './bridge.ts'

// What only a real connection does, or a real network to it. They need a bridge on this machine.
describe.skipIf(process.env.BRIDGE_URL)('a connection', () => {
  let bridge: TestBridge
  let network: TestNetwork
  let client: BridgeClient
  let page: ReturnType<typeof stubPage>

  beforeAll(async () => {
    bridge = await TestBridge.create()
    await bridge.start()
    return () => bridge.stop()
  }, 120_000)

  beforeEach(async () => {
    vi.useFakeTimers({ toFake: ['setInterval', 'clearInterval', 'setTimeout', 'clearTimeout'] })
    page = stubPage('visible')
    network = await TestNetwork.create(bridge)
    client = new BridgeClient(network.url)
    // This also moves the faked clock on, which connecting waits for.
    await vi.waitFor(() => expect(client.status).toBe('open'))
  })
  afterEach(() => {
    client.close()
    network.close()
    vi.useRealTimers()
    vi.unstubAllGlobals()
    vi.restoreAllMocks()
  })

  /** Returns once the pings right after connecting have been answered. */
  async function calm(): Promise<void> {
    for (let i = 0; i < 4; i++) await settled(client)
  }

  // As when a phone changes networks.
  it.each([
    ['after waking up', () => page.dispatchEvent(new Event('visibilitychange')), 5_000],
    ['while idle', () => vi.advanceTimersByTime(15_000), 20_000],
  ])('is replaced when it has gone silent: %s', async (_, act, timeout) => {
    const warn = vi.spyOn(console, 'warn').mockImplementation(() => {})
    const statuses: ConnectionStatus[] = []
    const room = client.join(uniqueTopic(), { id: 'one', info: 1 })
    await entered(room)
    room.setState(1)
    await calm()
    client.onStatus((status) => statuses.push(status))

    network.goSilent()
    room.setState(2)
    act()
    // The regular ping isn't exactly 15 seconds after `calm`.
    vi.advanceTimersByTime(timeout - 1000)
    expect(statuses).toEqual([])
    vi.advanceTimersByTime(1000)
    await vi.waitFor(() => expect(statuses).toEqual(['connecting', 'open']))
    await settled(client)
    await settled(client)
    // It was lost with the connection.
    expect(room.state).toBe(2)
    // The bridge still has the old connection, but we are there only once.
    expect(room.members).toEqual([{ id: 'one', info: 1 }])
    expect(warn.mock.calls).toEqual([
      ['[event-bridge] the connection has gone silent, trying a new one'],
    ])
    expect(statuses).toEqual(['connecting', 'open'])
  })

  // As a laptop that sleeps with the page in view, which no event tells.
  it.each([
    ['visible', 14_000, 21_000],
    ['hidden', 70_000, 76_000],
  ] as const)('is checked when the page has slept: %s', async (visibility, short, long) => {
    vi.spyOn(console, 'warn').mockImplementation(() => {})
    const room = client.join(uniqueTopic(), { id: 'one' })
    await entered(room)
    await calm()
    page.visibilityState = visibility
    setClockForward(short)
    expect(room.ready).toBe(true)

    network.goSilent()
    setClockForward(long)
    expect(room.ready).toBe(false)
    const readies: boolean[] = []
    room.onChange(() => readies.push(room.ready))
    await vi.waitFor(() => expect(readies).toEqual([false]), { interval: 0 })
    vi.advanceTimersByTime(5_000)
    expect(client.status).toBe('connecting')
    await vi.waitFor(() => expect(room.ready).toBe(true), { timeout: 5000 })
  })

  it('is also checked when the last message to arrive is what wakes us', async () => {
    vi.spyOn(console, 'warn').mockImplementation(() => {})
    const room = client.join(uniqueTopic(), { id: 'one' })
    await entered(room)
    await calm()
    const woke = new Promise<void>((resolve) => {
      room.onChange(() => {
        // The answer to what we ask then is lost.
        network.goSilent()
        resolve()
      })
    })
    setClockForward(60_000)
    room.send('arrives')
    await woke
    vi.advanceTimersByTime(5_000)
    expect(client.status).toBe('connecting')
    await vi.waitFor(() => expect(room.ready).toBe(true), { timeout: 5000 })
  })

  it('gets more time after each that has gone silent, until one works', async () => {
    vi.spyOn(console, 'warn').mockImplementation(() => {})
    const goSilent = async (timeout: number) => {
      await calm()
      network.goSilent()
      vi.advanceTimersByTime(15_000 + timeout - 1000)
      expect(client.status).toBe('open')
      vi.advanceTimersByTime(1000)
      expect(client.status).toBe('connecting')
      await vi.waitFor(() => expect(client.status).toBe('open'), { timeout: 5000 })
    }
    await goSilent(20_000)
    await goSilent(40_000)
    await calm()
    vi.advanceTimersByTime(15_000)
    await goSilent(20_000)
  }, 15_000)

  it('is only replaced when it is silent', async () => {
    await calm()
    const onStatus = vi.fn()
    client.onStatus(onStatus)
    vi.advanceTimersByTime(15_000)
    page.dispatchEvent(new Event('visibilitychange'))
    page.dispatchEvent(new Event('online'))
    await calm()
    vi.advanceTimersByTime(20_000)
    expect(onStatus).not.toHaveBeenCalled()
  })

  it.each([1, 8])('is lost only once to a state that is too large: over %i MiB', async (size) => {
    const warn = vi.spyOn(console, 'warn').mockImplementation(() => {})
    const statuses: ConnectionStatus[] = []
    const room = client.join(uniqueTopic(), { id: 'one' })
    const onRefused = vi.fn()
    room.onStateRefused(onRefused)
    await entered(room)
    room.setState('fits')
    await calm()
    client.onStatus((status) => statuses.push(status))

    room.setState('x'.repeat(size * 1024 * 1024))
    await vi.waitFor(() => expect(statuses).toEqual(['connecting', 'open']), { timeout: 5000 })
    await calm()
    expect(statuses).toEqual(['connecting', 'open'])
    expect(room.state).toBe('fits')
    expect(room.pending).toBe(false)
    expect(onRefused.mock.calls).toEqual([['too large']])
    expect(warn.mock.calls).toEqual([[expect.stringContaining('(1009)')]])
  })
})
