import { beforeEach, describe, expect, it, vi } from 'vitest'
import { ClientRoom } from '../src/room.ts'

// What becomes of a state that was on its way when the connection was lost.

let isConnected: boolean
let isAwake: boolean
let states: unknown[]
let room: ClientRoom

const client = {
  send(frame: any) {
    if (isConnected && frame.op === 'publish') states.push(frame.data)
    return isConnected
  },
  publish: () => false,
  isAwake: () => isAwake,
  catchUp() {},
  forget() {},
}

const enter = (state: unknown) => room.receive({ op: 'room', topic: 't', state, members: [] })
const arrive = (data: unknown) =>
  room.receive({ op: 'message', topic: 't', seq: 1, data, state: true })

function lose(): void {
  isConnected = false
  room.disconnected()
}

function comeBack(state: unknown): void {
  isConnected = true
  states = []
  enter(state)
}

beforeEach(() => {
  isConnected = isAwake = true
  states = []
  room = new ClientRoom('t', { id: 'host', info: null }, client)
  enter({ round: 0 })
})

describe('after a lost connection', () => {
  it.each([
    ['none of them arrived', { round: 0 }, [{ round: 2 }]],
    ['only the first arrived', { round: 1 }, [{ round: 2 }]],
    ['all arrived', { round: 2 }, []],
    ['someone else cleared it', null, []],
    ['someone else set another', { round: 9 }, []],
  ])('sends the newest again if needed: %s', (_, found, sent) => {
    room.setState({ round: 1 })
    room.setState({ round: 2 })
    lose()
    comeBack(found)
    expect(room.state).toEqual(found)
    expect(states).toEqual(sent)
  })

  it('sends the newest of those set meanwhile, unless someone else set another', () => {
    for (const [found, sent] of [
      [{ round: 0 }, [{ round: 2 }]],
      [{ round: 9 }, []],
    ] as const) {
      enter({ round: 0 })
      lose()
      room.setState({ round: 1 })
      room.setState({ round: 2 })
      comeBack(found)
      expect(states).toEqual(sent)
      // Only once.
      lose()
      comeBack({ round: 9 })
      expect(states).toEqual([])
    }
  })

  it('does not send again what came back', () => {
    room.setState({ round: 1 })
    room.setState({ round: 2 })
    arrive({ round: 1 })
    arrive({ round: 2 })
    lose()
    comeBack(null)
    expect(states).toEqual([])
  })

  it('does not send again what may have been too large, but what was set after that', () => {
    room.setState({ round: 1 })
    room.giveUpSent('too large')
    lose()
    comeBack({ round: 0 })
    expect(states).toEqual([])

    room.setState({ round: 1 })
    room.giveUpSent('too large')
    lose()
    room.setState({ round: 2 })
    comeBack({ round: 0 })
    expect(states).toEqual([{ round: 2 }])
  })

  it('knows the state from before, even if the game has changed that object', () => {
    lose()
    const state = room.state as { round: number }
    state.round = 5
    room.setState(state)
    comeBack({ round: 0 })
    expect(states).toEqual([{ round: 5 }])
  })

  it('tells of a refusal only while a state is on its way', () => {
    const listener = vi.fn(() => expect(room.pending).toBe(false))
    const off = room.onStateRefused(listener)
    room.giveUpSent('full')
    expect(listener).not.toHaveBeenCalled()
    room.setState({ round: 1 })
    room.giveUpSent('full')
    room.giveUpSent('full')
    expect(listener.mock.calls).toEqual([['full']])
    off()
    room.setState({ round: 1 })
    room.giveUpSent('full')
    expect(listener).toHaveBeenCalledOnce()
  })

  it('still knows which are ours after some came back, and others in between', () => {
    room.setState({ round: 1 })
    room.setState({ round: 2 })
    room.setState({ round: 3 })
    arrive({ round: 1 })
    arrive({ round: 9 })
    lose()
    comeBack({ round: 2 })
    expect(states).toEqual([{ round: 3 }])
  })
})

describe('after sleep', () => {
  const sleep = () => {
    isAwake = false
    room.asleep()
  }
  const wake = () => {
    isAwake = true
    room.awake()
  }

  it.each([
    ['nobody has set another', () => {}, [{ round: 2 }]],
    ['someone else has set the same as before', () => arrive({ round: 0 }), [{ round: 2 }]],
    ['one of ours arrives late', () => arrive({ round: 1 }), [{ round: 2 }]],
    ['someone else has set another', () => arrive({ round: 9 }), []],
    ['the room has it already', () => (arrive({ round: 1 }), arrive({ round: 2 })), []],
  ])('sends the newest set before the bridge answered, if %s', (_, meanwhile, sent) => {
    room.setState({ round: 1 })
    states = []
    sleep()
    room.setState({ round: 5 })
    room.setState({ round: 2 })
    meanwhile()
    expect(states).toEqual([])
    wake()
    expect(states).toEqual(sent)
    // Only once.
    sleep()
    wake()
    expect(states).toEqual(sent)
  })

  it('does not send it after a newer one', () => {
    sleep()
    room.setState({ round: 1 })
    // Another room of this client is told first, and its listener sets the state here.
    isAwake = true
    room.setState({ round: 2 })
    room.awake()
    expect(states).toEqual([{ round: 2 }])
  })

  it('sends it after all if the connection turned out to be dead', () => {
    sleep()
    room.setState({ round: 2 })
    lose()
    isAwake = true
    expect(room.pending).toBe(true)
    comeBack({ round: 0 })
    expect(states).toEqual([{ round: 2 }])
  })
})

it('is not confused by the answer to an earlier join', () => {
  room = new ClientRoom('t', { id: 'host', info: null }, client)
  states = []
  room.setState('mine')
  enter(null)
  enter(null)
  expect(states).toEqual(['mine'])
  // It is still on its way, so it is sent again if the connection is lost now.
  lose()
  comeBack(null)
  expect(states).toEqual(['mine'])
})
