# @kazie/event-bridge-client

The client for [event-bridge](https://github.com/kazie/event-bridge), a small WebSocket pub/sub bridge. It reconnects by
itself and then subscribes again, using [partysocket](https://github.com/cloudflare/partykit/tree/main/packages/partysocket).
It depends on no framework.

```bash
pnpm add github:kazie/event-bridge#v1.0.0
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
- Messages published while we are disconnected are missed. Ask for the current state when `status` becomes `open` again.
- When a phone changes networks, it can take the browser a while to notice that the connection is dead. Until then
  `status` stays `open`. An app that has to know sends itself a message now and then and waits for its echo.
- `seq` starts over when the bridge restarts, which always means a reconnect.

## In tests and stories

`MemoryHub` stands in for the bridge, without a server. The same tests run against both.

```ts
import { MemoryHub } from '@kazie/event-bridge-client/memory'

const hub = new MemoryHub()
const host = hub.createClient()
const player = hub.createClient() // gets what the host publishes
```

Type your own code against the `Bridge` interface, which both implement.
