import { afterAll, afterEach, beforeAll, describe, expect, it, vi } from 'vitest'
import { type Bridge, BridgeClient } from '../src/index.ts'
import { MemoryHub } from '../src/memory.ts'
import { opened, settled, TestBridge, uniqueTopic } from './bridge.ts'

// The same tests for both, so that what passes against the hub in an app's tests also works for real. `BRIDGE_URL`
// tests against a bridge that is already running.
let url = process.env.BRIDGE_URL ?? ''
let bridge: TestBridge | undefined

beforeAll(async () => {
  if (url) return
  bridge = await TestBridge.create()
  await bridge.start()
  url = bridge.url
}, 120_000)
afterAll(() => bridge?.stop())

const hub = new MemoryHub()

describe.each<[string, () => Bridge]>([
  ['BridgeClient', () => new BridgeClient(url)],
  ['MemoryHub', () => hub.createClient()],
])('%s', (_name, createClient) => {
  const clients: Bridge[] = []
  afterEach(() => {
    for (const client of clients.splice(0)) client.close()
  })

  async function connect(): Promise<Bridge> {
    const client = createClient()
    clients.push(client)
    await opened(client)
    return client
  }

  it('delivers what others publish, numbered from 1', async () => {
    const player = await connect()
    const host = await connect()
    const topic = uniqueTopic()
    const handler = vi.fn()
    player.subscribe(topic, handler)
    await settled(player)
    expect(host.publish(topic, { type: 'state', round: 1 })).toBe(true)
    host.publish(topic, null)
    await vi.waitFor(() => expect(handler).toHaveBeenCalledTimes(2))
    expect(handler.mock.calls).toEqual([
      [{ type: 'state', round: 1 }, 1],
      [null, 2],
    ])
  })

  it('delivers our own messages too, unless they opt out', async () => {
    const player = await connect()
    const peer = await connect()
    const topic = uniqueTopic()
    const own = vi.fn()
    const others = vi.fn()
    player.subscribe(topic, own)
    peer.subscribe(topic, others)
    await settled(peer)
    player.publish(topic, 'a')
    player.publish(topic, 'b', { echo: false })
    player.publish(topic, 'c', { echo: true })
    await vi.waitFor(() => expect(others).toHaveBeenCalledTimes(3))
    await settled(player)
    expect(own.mock.calls).toEqual([
      ['a', 1],
      ['c', 3],
    ])
  })

  it('keeps topics apart', async () => {
    const client = await connect()
    const [one, two] = [uniqueTopic(), uniqueTopic()]
    const onOne = vi.fn()
    const onTwo = vi.fn()
    client.subscribe(one, onOne)
    client.subscribe(two, onTwo)
    client.publish(one, 1)
    client.publish(two, 2)
    await settled(client)
    expect(onOne.mock.calls).toEqual([[1, 1]])
    expect(onTwo.mock.calls).toEqual([[2, 1]])
  })

  it('unsubscribes one handler at a time', async () => {
    const client = await connect()
    const topic = uniqueTopic()
    const first = vi.fn()
    const second = vi.fn()
    const offFirst = client.subscribe(topic, first)
    const offSecond = client.subscribe(topic, second)
    client.publish(topic, 1)
    await settled(client)
    offFirst()
    offFirst()
    client.publish(topic, 2)
    await settled(client)
    offSecond()
    client.publish(topic, 3)
    await settled(client)
    client.subscribe(topic, first)
    client.publish(topic, 4)
    await settled(client)
    expect(first.mock.calls).toEqual([
      [1, 1],
      [4, 4],
    ])
    expect(second.mock.calls).toEqual([
      [1, 1],
      [2, 2],
    ])
  })

  it('counts every subscription, even of the same handler', async () => {
    const client = await connect()
    const topic = uniqueTopic()
    const handler = vi.fn()
    const offFirst = client.subscribe(topic, handler)
    const offSecond = client.subscribe(topic, handler)
    offFirst()
    offFirst()
    client.publish(topic, 1)
    await settled(client)
    offSecond()
    client.subscribe(topic, handler)
    offSecond()
    client.publish(topic, 2)
    await settled(client)
    expect(handler.mock.calls).toEqual([
      [1, 1],
      [2, 2],
    ])
  })

  it('delivers nothing from before the subscription', async () => {
    const client = await connect()
    const topic = uniqueTopic()
    const handler = vi.fn()
    client.publish(topic, 'missed')
    client.subscribe(topic, handler)
    client.publish(topic, 'seen')
    await settled(client)
    expect(handler.mock.calls).toEqual([['seen', 2]])
  })

  it('warns about what the bridge refuses, and goes on', async () => {
    const client = await connect()
    const warn = vi.spyOn(console, 'warn').mockImplementation(() => {})
    const topic = uniqueTopic()
    const handler = vi.fn()
    client.subscribe(topic, handler)
    client.publish(topic, undefined)
    client.subscribe(' ', handler)
    client.publish('x'.repeat(257), 1)
    client.publish(topic, 1)
    await settled(client)
    expect(warn.mock.calls).toEqual([
      ['[event-bridge] Malformed message'],
      ['[event-bridge] Invalid topic'],
      ['[event-bridge] Invalid topic'],
    ])
    expect(handler.mock.calls).toEqual([[1, 1]])
    warn.mockRestore()
  })

  it('refuses what the bridge refuses, also when unsubscribing, and nothing after close()', async () => {
    const client = await connect()
    const warn = vi.spyOn(console, 'warn').mockImplementation(() => {})
    client.subscribe(' ', () => {})()
    await vi.waitFor(() => expect(warn).toHaveBeenCalledTimes(2))
    for (let i = 0; i < 101; i++) client.subscribe(`${i}`, () => {})
    await vi.waitFor(() => expect(warn).toHaveBeenLastCalledWith('[event-bridge] Too many topics'))
    client.close()
    client.subscribe(' ', () => {})
    await new Promise((resolve) => setTimeout(resolve, 50))
    expect(warn).toHaveBeenCalledTimes(3)
    warn.mockRestore()
  })

  it('gives everyone the message when one handler throws', async () => {
    const client = await connect()
    const topic = uniqueTopic()
    const handler = vi.fn()
    const uncaught = vi.fn()
    process.setUncaughtExceptionCaptureCallback(uncaught)
    try {
      client.subscribe(topic, () => {
        throw new Error('a bug')
      })
      client.subscribe(topic, handler)
      client.publish(topic, 1)
      await settled(client)
      await vi.waitFor(() => expect(uncaught).toHaveBeenCalledOnce())
    } finally {
      process.setUncaughtExceptionCaptureCallback(null)
    }
    expect(handler).toHaveBeenCalledOnce()
  })

  it('leaves out those who are gone by their turn', async () => {
    const client = await connect()
    const topic = uniqueTopic()
    const unsubscribed = vi.fn()
    const closed = vi.fn()
    let off = () => {}
    client.subscribe(topic, () => off())
    off = client.subscribe(topic, unsubscribed)
    client.subscribe(topic, () => client.close())
    client.subscribe(topic, closed)
    client.publish(topic, 1)
    await vi.waitFor(() => expect(client.status).toBe('closed'))
    expect(unsubscribed).not.toHaveBeenCalled()
    expect(closed).not.toHaveBeenCalled()
  })

  it('tells every status listener, as often as it was added, even when one throws', async () => {
    const client = await connect()
    const uncaught = vi.fn()
    const listener = vi.fn()
    process.setUncaughtExceptionCaptureCallback(uncaught)
    try {
      client.onStatus(() => {
        throw new Error('a bug')
      })
      const off = client.onStatus(listener)
      client.onStatus(listener)
      client.onStatus(listener)
      off()
      off()
      client.close()
      expect(listener.mock.calls).toEqual([['closed'], ['closed']])
      await vi.waitFor(() => expect(uncaught).toHaveBeenCalledOnce())
    } finally {
      process.setUncaughtExceptionCaptureCallback(null)
    }
  })

  it('hands over data as it was when published', async () => {
    const client = await connect()
    const topic = uniqueTopic()
    const handler = vi.fn()
    client.subscribe(topic, handler)
    const data = { score: 1, gone: undefined }
    client.publish(topic, data)
    data.score = 2
    await settled(client)
    const [received] = handler.mock.calls[0]!
    expect(received).toStrictEqual({ score: 1 })
  })

  it('is done after close()', async () => {
    const client = await connect()
    const peer = await connect()
    const topic = uniqueTopic()
    const handler = vi.fn()
    const onStatus = vi.fn()
    const unsubscribe = client.subscribe(topic, handler)
    client.onStatus(onStatus)
    await settled(client)
    const warn = vi.spyOn(console, 'warn')
    client.close()
    client.close()
    expect(client.status).toBe('closed')
    expect(onStatus.mock.calls).toEqual([['closed']])
    expect(client.publish(topic, 1)).toBe(false)
    peer.publish(topic, 2)
    await settled(peer)
    expect(handler).not.toHaveBeenCalled()
    unsubscribe()
    expect(warn).not.toHaveBeenCalled()
  })
})
