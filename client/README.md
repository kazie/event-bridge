# @kazie/event-bridge-client

The client for [event-bridge](https://github.com/kazie/event-bridge), a small WebSocket pub/sub bridge. It reconnects by
itself and then subscribes again, using [partysocket](https://github.com/cloudflare/partykit/tree/main/packages/partysocket).
It depends on no framework.

```bash
pnpm add github:kazie/event-bridge#v1.1.0
```

```ts
import { BridgeClient } from '@kazie/event-bridge-client'

const bridge = new BridgeClient('wss://bridge.example.com/ws') // connects right away

const unsubscribe = bridge.subscribe('my-game/ABCDE', (data, seq) => {
  // `seq` numbers the topic's messages, the same for everyone: the lowest was first.
})

bridge.publish('my-game/ABCDE', { type: 'buzz' }) // we get it too, if we are subscribed
bridge.publish('my-game/ABCDE', { type: 'typing' }, { echo: false }) // everyone but us
bridge.publish('my-game/ABCDE', { type: 'heartbeat' }, { volatile: true }) // now or never

bridge.status // 'connecting', 'open' or 'closed'
const stop = bridge.onStatus((status) => {})
bridge.close()
```

- `publish` returns whether the message was sent now. While disconnected, up to 100 messages are kept (the oldest go
  first) and sent after reconnecting, except `volatile` ones.
- The bridge hangs up on a message over its size limit, 1 MiB by default. That also loses what was sent right after it,
  and leaves a warning in the console.
- `data` arrives as `unknown`: anyone can publish to a topic, so check it before use.
- Messages published while we are disconnected are missed. A room has the current state when we are back.
- When a phone changes networks or wakes up, the connection may be dead without the browser noticing. The client asks the
  bridge for a sign of life every 15 seconds, and when the page or the network comes back. Without one within 20 seconds,
  or 5 after coming back, it makes a new connection. The next gets twice as long, for when the network is only slow. What
  was published in between is lost, although `publish` returned `true`.
- `seq` starts over when the bridge restarts, which always means a reconnect.

## Rooms

Most games need the same things: a state that everyone sees, also those who come later or were away, and who is there.
That is a room. It is a topic as well, so messages work as above.

```ts
const room = bridge.join('my-game/ABCDE', {
  id: playerId, // keep it in sessionStorage: the same after a reload is the same member
  info: { name: 'Ada' }, // what the others should know
})

room.setState({ round: 1 }) // for everyone, now and later
room.send({ type: 'buzz' }) // a message, with the options of `publish`
room.setInfo({ name: 'Ada', isReady: true })

room.ready // whether these are current: false until the bridge has answered, and while disconnected
room.state // the latest that anyone set, or null
room.members // [{ id, info }, …], ourselves included, in the order they joined

const stop = room.onChange(() => {}) // one of those three has changed
const off = room.onMessage((data, seq) => {}) // messages, without the changes of the state
room.leave()
```

- **Everyone sees the same**, in the same order. If two set the state at once, the last one wins, also for the other. So
  `room.state` only changes when the bridge says so, a moment after `setState`.
- **`setState` while disconnected** keeps the newest, and sends it when we are back, unless the state is no longer the one we
  last saw: someone else has changed it, or the bridge has lost it in a crash. Right after `join` it is the same: that
  sets the state of a new room, and leaves one that has a state alone. So if a state must not get lost, look at
  `room.state` once the room is `ready`.
- **The host** is up to the game. `room.members[0]` has been there the longest, and is the same for everyone. Someone who
  reloads the page keeps their place, but after the bridge restarts the order is new. So a game that hands the host's role
  on may better keep the host's id in the state, and choose another when that member is gone.
- **Who is away** are the players in the state who aren't in `members`. It takes over a minute until a phone that
  vanished is gone from there, and 5 seconds after closing the page.
- `state`, `info` and `data` are `unknown`: anyone can join a room, so check them before use. The state is also stored on
  the bridge for up to two days, so keep secrets out of it, or encrypt them.
- A state is at most 1 MiB, like any message. States up to 16 KiB have their own space on the bridge, which larger
  ones can't fill. One that the bridge refuses is not sent again, and leaves a warning in the console. `join` and
  `setInfo` throw an error if `info` is over 1 KiB.
- A topic is either joined or subscribed to. Doing both, or joining twice, throws an error.

## The time

`bridge.now()` is the bridge's clock in milliseconds, which is one clock for everyone. Phones' own clocks can be minutes
off. It is measured as NTP does it, from the fastest of several answers. `bridge.clockError` says how many milliseconds
it may be off at most: on wifi a few, on a bad mobile connection perhaps a hundred. It is `Infinity` until the first
answer, which comes before a room is `ready`.

- **A countdown:** yes. Put the time it ends in the state, and work out what is left whenever you show it.
- **Showing something to everyone at once:** yes. Publish that it appears at `bridge.now() + 500`, instead of showing it
  on arrival.
- **Closing the answers:** the players' screens stop at 0. An answer sent just before needs time to arrive, so the host
  closes a second later, with a message: what has a lower `seq` counts.
- **Who was first:** no, that is what `seq` is for. A time that a player sends can be wrong, or made up.
- **Sound from several phones in one room:** no. The ear notices smaller differences.

## In tests and stories

`MemoryHub` stands in for the bridge, without a server. The same tests run against both.

```ts
import { MemoryHub } from '@kazie/event-bridge-client/memory'

const hub = new MemoryHub()
const host = hub.createClient()
const player = hub.createClient() // gets what the host publishes

hub.stop() // as when the bridge restarts: everyone is `connecting`, and only rooms' states are kept
hub.start()
```

Type your own code against the `Bridge` interface, which both implement.
