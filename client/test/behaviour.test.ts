import { afterAll, afterEach, beforeAll, describe, expect, it, onTestFinished, vi } from 'vitest'
import { type Bridge, BridgeClient, type Room } from '../src/index.ts'
import { MemoryHub } from '../src/memory.ts'
import { entered, opened, settled, TestBridge, uniqueTopic } from './bridge.ts'

// The same tests for both, so that what passes against the hub in an app's tests also works for real. `BRIDGE_URL`
// tests against a bridge that is already running.
let url = process.env.BRIDGE_URL ?? ''
let bridge: TestBridge | undefined
const isLocal = /127\.0\.0\.1|localhost|^$/.test(url)

beforeAll(async () => {
  if (url) return
  bridge = await TestBridge.create()
  await bridge.start()
  url = bridge.url
}, 120_000)
afterAll(() => bridge?.stop())

const hub = new MemoryHub()

/** What the test's callbacks throw, which would otherwise make it fail. */
function captureUncaught() {
  const uncaught = vi.fn()
  process.setUncaughtExceptionCaptureCallback(uncaught)
  onTestFinished(() => process.setUncaughtExceptionCaptureCallback(null))
  return uncaught
}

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
    const uncaught = captureUncaught()
    client.subscribe(topic, () => {
      throw new Error('a bug')
    })
    client.subscribe(topic, handler)
    client.publish(topic, 1)
    await settled(client)
    await vi.waitFor(() => expect(uncaught).toHaveBeenCalledOnce())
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
    const listener = vi.fn()
    const uncaught = captureUncaught()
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

  const ids = (room: Room) => room.members.map((member) => member.id)

  it('shows a late joiner the latest state and who is there', async () => {
    const topic = uniqueTopic()
    const host = await connect()
    const room = host.join(topic, { id: 'host', info: { name: 'Ada' } })
    expect([room.ready, room.state, room.members]).toEqual([false, null, []])
    await entered(room)
    room.setState({ round: 1 })
    room.setState({ round: 2 })
    // Not before the bridge says so, which has everyone see the same order.
    expect(room.state).toBeNull()
    await settled(host)
    expect(room.state).toEqual({ round: 2 })

    const late = (await connect()).join(topic, { id: 'late' })
    await entered(late)
    expect(late.state).toEqual({ round: 2 })
    const members = [
      { id: 'host', info: { name: 'Ada' } },
      { id: 'late', info: null },
    ]
    expect(late.members).toEqual(members)
    await vi.waitFor(() => expect(room.members).toEqual(members))

    late.setState(null)
    await vi.waitFor(() => expect(room.state).toBeNull())
  })

  it('has everyone end up with the same state', async () => {
    const topic = uniqueTopic()
    const clients = [await connect(), await connect(), await connect()]
    const rooms = clients.map((client, i) => client.join(topic, { id: `${i}` }))
    await Promise.all(rooms.map(entered))
    for (let n = 0; n < 20; n++) rooms.forEach((room, i) => room.setState([i, n]))
    // Once their own have come back, they have the last one.
    await Promise.all(clients.map(settled))
    await Promise.all(clients.map(settled))
    expect(rooms[1]!.state).toEqual(rooms[0]!.state)
    expect(rooms[2]!.state).toEqual(rooms[0]!.state)
  })

  it('sets the state right after joining only in a new room', async () => {
    const topic = uniqueTopic()
    const client = await connect()
    const first = client.join(topic, { id: 'first' })
    const state = { from: 'first' }
    first.setState(state)
    state.from = 'changed later'
    await entered(first)
    await settled(client)
    expect(first.state).toEqual({ from: 'first' })
    const other = await connect()
    const second = other.join(topic, { id: 'second' })
    second.setState({ from: 'second' })
    await entered(second)
    await settled(other)
    expect(second.state).toEqual({ from: 'first' })
  })

  it('tells of changes, and only of those', async () => {
    const topic = uniqueTopic()
    const client = await connect()
    const other = await connect()
    const room = client.join(topic, { id: 'one', info: 1 })
    const seen: [ready: boolean, state: unknown, members: unknown][] = []
    room.onChange(() => seen.push([room.ready, room.state, room.members]))
    await settled(client)
    const peer = other.join(topic, { id: 'two', info: { seat: 1 } })
    peer.setInfo({ seat: 1 })
    peer.setInfo({ seat: 2 })
    await settled(other)
    peer.setState({ on: true })
    peer.send('a message')
    peer.leave()
    await settled(other)
    await settled(client)
    const one = { id: 'one', info: 1 }
    expect(seen).toEqual([
      [true, null, [one]],
      [true, null, [one, { id: 'two', info: { seat: 1 } }]],
      [true, null, [one, { id: 'two', info: { seat: 2 } }]],
      [true, { on: true }, [one, { id: 'two', info: { seat: 2 } }]],
      [true, { on: true }, [one]],
    ])
    // What hasn't changed is the same object, for games that compare.
    expect(seen[3]![2]).toBe(seen[2]![2])
    expect(seen[4]![1]).toBe(seen[3]![1])
  })

  it('delivers messages in a room, in order with the changes of its state', async () => {
    const topic = uniqueTopic()
    const client = await connect()
    const room = client.join(topic, { id: 'one' })
    const seen: unknown[] = []
    room.onMessage((data, seq) => seen.push([data, seq, room.state]))
    room.send('a')
    room.setState(1)
    await entered(room)
    room.send('b')
    room.setState(2)
    room.send('c', { echo: false })
    room.send('d')
    await settled(client)
    expect(seen).toEqual([
      ['a', 1, null],
      ['b', 3, 1],
      ['d', 6, 2],
    ])
  })

  it('shows those who only subscribe nothing but messages', async () => {
    const topic = uniqueTopic()
    const subscriber = await connect()
    const handler = vi.fn()
    subscriber.subscribe(topic, handler)
    await settled(subscriber)
    const client = await connect()
    const room = client.join(topic, { id: 'one' })
    await entered(room)
    room.setState(1)
    room.send(2)
    room.leave()
    await settled(client)
    await settled(subscriber)
    expect(handler.mock.calls).toEqual([
      [1, 1],
      [2, 2],
    ])
  })

  it('counts two clients with the same id as one member', async () => {
    const topic = uniqueTopic()
    const [watcher, one, two] = [await connect(), await connect(), await connect()]
    const room = watcher.join(topic, { id: 'watcher' })
    await entered(room)
    const tabs = [one.join(topic, { id: 'ada' }), two.join(topic, { id: 'ada' })]
    await Promise.all(tabs.map(entered))
    expect(ids(tabs[1]!)).toEqual(['watcher', 'ada'])
    tabs[0]!.leave()
    await settled(one)
    await settled(watcher)
    expect(ids(room)).toEqual(['watcher', 'ada'])
    // Closing leaves too, and at once.
    two.close()
    await vi.waitFor(() => expect(ids(room)).toEqual(['watcher']), 1000)
  })

  it('says whether a state of ours is still on its way', async () => {
    const topic = uniqueTopic()
    const [client, other] = [await connect(), await connect()]
    const room = client.join(topic, { id: 'one' })
    const others = other.join(topic, { id: 'other' })
    room.setState(1)
    expect(room.pending).toBe(true)
    await Promise.all([entered(room), entered(others)])
    const seen: unknown[] = []
    room.onChange(() => seen.push([room.state, room.pending]))
    others.setState('theirs')
    await settled(other)
    await settled(client)
    expect(room.pending).toBe(false)
    seen.length = 0
    room.setState(2)
    room.setState(3)
    expect(room.pending).toBe(true)
    await settled(client)
    expect(seen).toEqual([
      [2, true],
      [3, false],
    ])
  })

  it('tells who has been missing for too long, until they are back', async () => {
    const topic = uniqueTopic()
    const [client, other] = [await connect(), await connect()]
    const room = client.join(topic, { id: 'one' })
    const seen: string[][] = []
    room.onChange(() => seen.push([...room.gone]))
    room.expect(['one', 'other', 'never'], 100)
    expect(room.gone.size).toBe(0)
    const others = other.join(topic, { id: 'other' })
    await entered(others)
    await vi.waitFor(() => expect([...room.gone]).toEqual(['never']))
    others.leave()
    await vi.waitFor(() => expect([...room.gone]).toEqual(['never', 'other']))
    // It was a change, and told as one.
    expect(seen.at(-1)).toEqual(['never', 'other'])
    const { gone } = room
    room.expect(['one', 'other'], 100)
    expect([...room.gone]).toEqual(['other'])
    expect([...gone]).toEqual(['never', 'other'])

    const again = other.join(topic, { id: 'other' })
    await vi.waitFor(() => expect(room.gone.size).toBe(0))
    again.leave()
    await vi.waitFor(() => expect(room.gone.size).toBe(1))
    room.leave()
    expect(room.gone.size).toBe(0)
  })

  it('is done with a room after leave(), and can join again', async () => {
    const topic = uniqueTopic()
    const client = await connect()
    const listener = vi.fn()
    const first = client.join(topic, { id: 'one', info: 1 })
    await entered(first)
    first.onChange(listener)
    first.onMessage(listener)
    first.send(1)
    first.setState(1)
    first.leave()
    first.leave()
    expect(first.ready).toBe(false)
    expect(first.send(2)).toBe(false)
    first.setInfo(2)
    first.setState(2)
    const again = client.join(topic, { id: 'one', info: 3 })
    again.onMessage(listener)
    await settled(client)
    expect(listener).not.toHaveBeenCalled()
    expect([again.state, again.members]).toEqual([1, [{ id: 'one', info: 3 }]])
  })

  it('leaves out room listeners that left by their turn, even when one throws', async () => {
    const client = await connect()
    const late = vi.fn()
    const uncaught = captureUncaught()
    const room = client.join(uniqueTopic(), { id: 'one' })
    room.onChange(() => {
      room.leave()
      throw new Error('a bug')
    })
    room.onChange(late)
    await settled(client)
    expect(room.ready).toBe(false)
    await vi.waitFor(() => expect(uncaught).toHaveBeenCalledOnce())
    expect(late).not.toHaveBeenCalled()
  })

  it('either joins or subscribes to a topic', async () => {
    const client = await connect()
    const [joined, subscribed] = [uniqueTopic(), uniqueTopic()]
    const room = client.join(joined, { id: 'one' })
    const unsubscribe = client.subscribe(subscribed, () => {})
    expect(() => client.join(joined, { id: 'one' })).toThrow('already joined')
    expect(() => client.subscribe(joined, () => {})).toThrow('is joined')
    expect(() => client.join(subscribed, { id: 'one' })).toThrow('already subscribed')
    room.leave()
    unsubscribe()
    client.subscribe(joined, () => {})
    await entered(client.join(subscribed, { id: 'one' }))
  })

  it('throws at members the bridge would refuse, and stays who it was', async () => {
    const [client, other] = [await connect(), await connect()]
    const topic = uniqueTopic()
    // 1,024 bytes as JSON, and one more.
    const [largest, tooLarge] = ['é'.repeat(511), 'é'.repeat(511) + 'x']
    for (const member of [
      { id: 'one', info: tooLarge },
      { id: ' ' },
      { id: 'x'.repeat(257) },
      // Half an emoji.
      { id: 'a🎉'.slice(0, 2) },
    ]) {
      expect(() => client.join(topic, member)).toThrow('Invalid member')
    }
    for (const invalid of [' ', 'x'.repeat(257), 'a🎉'.slice(0, 2)]) {
      expect(() => client.join(invalid, { id: 'one' })).toThrow('Invalid topic')
    }
    const room = client.join(topic, { id: 'x'.repeat(256), info: largest })
    // Over another connection, so it could be first otherwise.
    await entered(room)
    const seen = other.join(topic, { id: 'other' })
    expect(() => room.setInfo(tooLarge)).toThrow('Invalid member')
    await settled(client)
    await settled(other)
    expect(seen.members[0]).toEqual({ id: 'x'.repeat(256), info: largest })
    room.setInfo(undefined)
    await settled(client)
    await settled(other)
    expect(seen.members[0]!.info).toBe(null)
  })

  it('knows the time once a room is ready', async () => {
    const client = await connect()
    await entered(client.join(uniqueTopic(), { id: 'one' }))
    expect(client.clockError).toBeLessThan(1000)
    if (isLocal) {
      // The bridge runs on this machine, so its clock is ours.
      expect(Math.abs(client.now() - Date.now())).toBeLessThanOrEqual(client.clockError + 1)
    }
  })
})
