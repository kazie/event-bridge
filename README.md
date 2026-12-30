# @kazie/event-bridge-client

The client for [event-bridge](https://github.com/kazie/event-bridge), a small WebSocket pub/sub bridge. It reconnects by
itself and then subscribes again, using [partysocket](https://github.com/cloudflare/partykit/tree/main/packages/partysocket).
It depends on no framework.

```bash
pnpm add github:kazie/event-bridge#v1.4.0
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
  first) and sent after reconnecting. When the page or the network has just come back, they wait too, until the bridge
  has answered, and what you send after them waits behind them. `volatile` ones never wait: they are sent at once if
  there seems to be a connection, and dropped if not.
- The bridge hangs up on a message over its size limit, 1 MiB by default. That also loses what was sent right after it,
  and leaves a warning in the console.
- `data` arrives as `unknown`: anyone can publish to a topic, so check it before use.
- Messages published while we are disconnected are missed. A room has the current state when we are back.
- When a phone changes networks or wakes up, the connection may be dead without the browser noticing. The client asks the
  bridge for a sign of life every 15 seconds, and when the page or the network comes back. Without one within 20 seconds,
  or 5 after coming back, it makes a new connection. The next gets twice as long, for when the network is only slow. What
  was published over the dead one is lost, although `publish` returned `true`.
- The bridge takes the same signs from us: a page in a room that has been frozen for two minutes, as browsers do with
  hidden ones, is disconnected, and comes back when it runs again.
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

room.ready // whether these are current: false until the bridge has answered, while disconnected, and after sleep
room.state // the latest that anyone set, or null
room.members // [{ id, info }, …], ourselves included, in the order they joined

room.expect(playerIds, 60_000) // who should be there, again whenever that changes
room.gone // the ids of those who have been missing for that long, as a Set
room.pending // whether a state that we have set is still on its way

const stop = room.onChange(() => {}) // `ready`, `state`, `members` or `gone` has changed
const off = room.onMessage((data, seq) => {}) // messages, without the changes of the state
room.onStateRefused((reason) => {}) // the bridge didn't take the state that we set: 'full' or 'too large'
room.leave()
```

- **Everyone sees the same**, in the same order. If two set the state at once, the last one wins, also for the other. So
  `room.state` only changes when the bridge says so, a moment after `setState`. Until then `room.pending` is true, and what
  arrives is older than ours.
- **`setState` while the room isn't `ready`** may do nothing. The newest is kept, and sent once the room is `ready`, unless
  the state is no longer the one we last saw: someone else has changed it, or the bridge has lost it in a crash. So right
  after `join` it sets the state of a new room, and leaves one that has a state alone. If a state must not get lost, look
  at `room.state` once the room is `ready`.
- **What has changed** in `onChange`: compare `room.state` and `room.members` with `!==` to those of last time. They are the
  same objects until they change. After a lost connection they are new ones, even if nothing has changed.
- **The host** is up to the game. `room.members[0]` has been there the longest, and is the same for everyone. Someone who
  reloads the page keeps their place, but after the bridge restarts the order is new. So a game that hands the host's role
  on may better keep the host's id in the state, and choose another when that member is gone.
- **If the host is always the same page**, because only that one has the whole game, its own state is the right one. So when
  the room becomes `ready` with another state, it sets its own. If another one arrives later while nothing is `pending`, it
  does so after a few seconds, not at once. One that was refused as `too large` it leaves out until the game has changed it.
  - Two open tabs of the same host would still replace each other's state every few seconds. Where that can happen, let
    only one of them be the host, for example with the browser's `navigator.locks`.
  - Don't do any of this where the role moves on: a page that was away would replace the game that went on without it.
- **Who is away** are the players in the state who aren't in `members`. It takes over a minute until a phone that
  vanished is gone from there, over two for a page that the browser has frozen, and 5 seconds after closing the page. Give
  them some more time with `expect`, at least 15 seconds: when the bridge restarts, everyone needs up to 10 to be back. The
  time only counts while the room is `ready`, and starts over when it is again. So nobody is `gone` just because we were.
- **After sleep** a page still believes what it knew before, and its timers are overdue. So `ready` is false from the
  first moment until the bridge has answered. Look at it in timers of your own that decide something for everyone. Sleep
  that is too short to tell from a slow page goes unnoticed: up to 20 seconds, or 75 in a hidden page.
- **Only a lost connection loses messages.** After sleep they all arrive before the room is `ready`. So if a host
  has to make up for lost ones, such as by opening the buzzers again, it takes note when `bridge.onStatus` says `open`,
  and does it once the room is `ready`. When `ready` returns without that, it only slept.
- **Before you `leave()`** after setting a state, such as one that hands the host's role on, look whether the room is `ready`.
  If it isn't, the state is dropped with the room: someone else may have set a newer one that we don't know of yet.
- **`leave()`** reaches the others a moment later. A host that makes everyone in `members` a player could add us again
  because of a message that we sent just before. If so, call `setInfo(null)` first, and have it look at `info`.
- `state`, `info` and `data` are `unknown`: anyone can join a room, so check them before use. The state is also stored on
  the bridge for up to two days, so keep secrets out of it, or encrypt them.
- A state is at most 1 MiB, like any message. States up to 16 KiB have their own space on the bridge, which larger ones
  can't fill. `info` is at most 1 KiB: `join` and `setInfo` throw an error if it is more.
- **A state that the bridge refuses** is not sent again. It leaves a warning in the console and calls `onStateRefused`, so
  that the host can tell the players.
  - `full`: there is no space for it now. Try again after ten seconds or so, with the state that the game has by then.
  - `too large`: something that we sent was over the limit: this state, or another one or a message from the same moment.
    Don't set the same one again, neither there nor in `onChange` once the room is `ready` again: it costs the connection
    every time.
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

hub.disconnect(player) // as when only that one loses its connection: the others see it leave 5 seconds later
hub.reconnect(player)

hub.sleep(player) // as when that page sleeps: not `ready`, and nothing arrives, but its overdue timers run
hub.wake(player) // what has happened meanwhile arrives, and then it is `ready`

hub.isFull = true // it refuses new states
```

Type your own code against the `Bridge` interface, which both implement.
