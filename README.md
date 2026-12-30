# event-bridge

A small WebSocket pub/sub bridge for web apps without a backend of their own, such as party games on a static site.
Clients subscribe to topics, and whatever is published to a topic reaches all of its subscribers, numbered and in one
order. They can also join a topic as a room, which has a list of who is there and a latest state for those who come
later. Messages aren't stored, and there are no accounts: anyone who can reach the bridge can use any topic, so an app
that needs privacy puts something unguessable in the topic's name, like a room code.

It is written in Rust with [axum](https://github.com/tokio-rs/axum) and [tokio](https://tokio.rs), and comes with a
[TypeScript client](client/README.md):

```ts
import { BridgeClient } from '@kazie/event-bridge-client'

const bridge = new BridgeClient('wss://bridge.example.com/ws')
bridge.subscribe('my-game/ABCDE', (data, seq) => console.log(seq, data))
bridge.publish('my-game/ABCDE', { type: 'buzz', player: 'Ada' })

const room = bridge.join('my-game/FGHIJ', { id: 'player-1', info: { name: 'Ada' } })
room.onChange(() => console.log(room.state, room.members))
room.setState({ round: 1 })
```

## API

This is what clients rely on. `tests/bridge/contract.rs` checks it over the wire.

### `WS /ws`

Every frame is a JSON object with an `op` field. Topics are any non-blank string of at most 256 characters; using
`/` to namespace them per app (e.g. `my-game/ABCDE`) is a convention, not a requirement.

Client → bridge:

```json
{"op": "subscribe",   "topic": "my-game/ABCDE"}
{"op": "unsubscribe", "topic": "my-game/ABCDE"}
{"op": "publish",     "topic": "my-game/ABCDE", "data": {"any": "json"}}
{"op": "publish",     "topic": "my-game/ABCDE", "data": {"any": "json"}, "echo": false}
{"op": "publish",     "topic": "my-game/ABCDE", "data": {"any": "json"}, "state": true}
{"op": "join",        "topic": "my-game/ABCDE", "id": "player-1", "info": {"any": "json"}}
{"op": "ping"}
{"op": "ping",        "regular": true}
```

Bridge → client:

```json
{"op": "message", "topic": "my-game/ABCDE", "seq": 42, "data": {"any": "json"}}
{"op": "error",   "message": "Invalid topic"}
{"op": "error",   "message": "Too much state", "topic": "my-game/ABCDE"}
{"op": "room",    "topic": "my-game/ABCDE", "state": {"any": "json"}, "members": [{"id": "player-1", "info": {"any": "json"}}]}
{"op": "member",  "topic": "my-game/ABCDE", "id": "player-2", "info": null}
{"op": "left",    "topic": "my-game/ABCDE", "id": "player-2"}
{"op": "pong",    "time": 1798600000000}
```

- **Ordering:** the bridge numbers every message with a per-topic `seq`, starting at 1 and increasing by one. Every
  subscriber receives a topic's messages in increasing `seq` order, so all subscribers see the same sequence. A gap in
  `seq` only means that messages were published while the client wasn't subscribed, or were its own without echo.
  There is no order between different topics.
- **Restarts:** `seq` starts over from 1 when the bridge restarts. That closes every connection (code 1001), so clients
  should reset their last-seen `seq` whenever they reconnect.
  (It also starts over for topics without subscribers once more than 100,000 topics have been used.)
- **Echo:** a publisher that is subscribed to the topic receives its own message too, with the same `seq` as everyone
  else. Send `"echo": false` to opt out.
- **Data:** `data` is any valid JSON, and is passed on exactly as it was written. Unknown fields next to it are ignored,
  and so are binary frames.
- **Errors:** a frame the bridge can't use is answered with an `error`, and the connection stays open: `Malformed
  message`, `Invalid topic`, or `Too many topics` for more than 100 subscriptions on one connection, or when 5,000 topics
  already have subscribers. Those below add `Invalid member` and `Too much state`.
- **Answers:** an `error` or `pong` comes after everything that was waiting for the client when its frame was handled. So
  after a `pong` it knows all that happened before.
- **Slow clients:** a slow client never delays anyone else. One that falls more than 1024 messages behind on a topic,
  or needs more than 60 seconds to accept one, is disconnected with close code 1013 (try again later).
- **Dead clients:** the bridge pings every connection every 15 seconds and drops it (1011) if no pong arrives within
  60 seconds. Browsers answer by themselves, but some libraries only do so while the program is reading, so keep
  reading even if you only publish, or use `POST /publish`.
- **Message size:** a message over 1 MiB (`--max-message-bytes`) is not published, and the bridge closes the connection
  (1009).
- Delivery is fire-and-forget; nothing is stored for subscribers that connect later, except a room's state.

#### Rooms

Those who only `subscribe` get no other frames than `message` and `error`, whatever others do. New kinds of frames may be
added, so ignore those you don't know.

- **State:** a message with `"state": true` is one like any other, which subscribers get with `"state": true` at its end.
  The bridge also keeps it, in place of the one before, for those who `join` later. With `"data": null` there is no state
  any more. It is forgotten two days after its last change, unless someone still subscribes to the topic.
- **Joining:** `join` subscribes, if we haven't yet, and lists us as a member. The answer is a `room`: the latest state, or
  `null`, and all members in the order they joined, ourselves included. What comes after it is what has happened since,
  in the same order for everyone: messages, and to members also `member` and `left`. Those two and `room` have no `seq`.
- **Members:** `member` means that someone has joined or changed their `info`; that includes ourselves. `join` again to
  change our own. An `id` is any non-blank string of at most 256 characters, and `info` any JSON of at most 1 KiB
  (default `null`), or the answer is `Invalid member`.
- **Leaving:** `unsubscribe` leaves at once. When a connection ends without that, its member stays for another 5 seconds,
  so that reloading a page goes unnoticed. A phone that vanishes is a dead client first, so it takes over a minute.
- **Frozen pages:** browsers answer the bridge's own pings even for a page that they have frozen. So a client can promise
  to go on sending pings, with `"regular": true` (see below). If a member then sends none for two minutes, its connection
  is closed (1011). Every 15 seconds is a good pace: hidden pages may be held to one a minute.
- **Same id:** connections with the same `id` are one member, who leaves with the last of them.
- **Restarts:** the members are gone, until they join again. States outlive a restart if the bridge has a `--state-file`; a
  crash can lose the last second.
- **Too much state:** all states up to 16 KiB together may take 64 MiB, and all larger ones another 64 MiB. Beyond that,
  the bridge forgets those of topics that nobody is in, and if that isn't enough, refuses the message: it isn't published
  either. This is the only error that names its `topic`.

#### Time

`ping` is answered with `pong`, for browsers, which can't see whether a connection is still alive. Its `time` is the
bridge's clock in milliseconds since 1970, which doesn't jump while the bridge runs. It was read between the `ping` and
the `pong`, so taking the middle of the two is off by at most half the time between them.

### `POST /publish`

Publishes without holding a WebSocket open. The body is the same `publish` frame used over the WebSocket.
Responds `202 Accepted` with `{"op":"published","topic":"…","seq":42}`, or `400 Bad Request` if the body is not a
valid publish frame or the topic is invalid, or `413 Payload Too Large` if it is over `--max-message-bytes`, or
`503 Service Unavailable` for `Too much state`.

```bash
curl localhost:8080/publish -d '{"op":"publish","topic":"my-game/ABCDE","data":{"type":"pause"}}'
```

### `GET /health`

`{"status":"ok","version":"1.2.0","commit":"0123456789ab","connections":3,"topics":2,"states":1,"saving":true}`, where
`topics` are those with a subscriber, `states` those with a state, and `saving` tells whether states are being saved:
`false` without a `--state-file`, or if it can't be written.

## Running it

```bash
just dev                    # from source, on localhost:8080
just image                  # or build the container image, localhost/event-bridge
podman run --rm --read-only --cap-drop all -p 127.0.0.1:8080:8080 localhost/event-bridge
```

| Argument | Variable | Default |
|---|---|---|
| `--host` | `BRIDGE_HOST` | `0.0.0.0` |
| `--port` | `BRIDGE_PORT` | `8080` |
| `--max-message-bytes` | `BRIDGE_MAX_MESSAGE_BYTES` | `1048576` (1 MiB) |
| `--state-file` | `BRIDGE_STATE_FILE` | None: the rooms' states don't outlive a restart |

It logs to stderr, as JSON unless that is a terminal; `RUST_LOG` picks what (default `info`). Topics are never logged,
since they may hold room codes. `event-bridge health` asks the running bridge whether it is well, for a container's
health check.

The state file is a [redb](https://www.redb.org) database, and only a copy: the bridge works from memory and writes what
changed once a second. If the file can't be used, the bridge logs an error and runs without; deleting the file loses
nothing but paused games. To see what is in it, also while the bridge runs:

```bash
podman exec event-bridge /event-bridge states                    # each topic with its age and size
podman exec event-bridge /event-bridge states my-game/ABCDE      # one state
```

[`deploy/systemd/`](deploy/systemd) has a systemd user unit for the container. Behind a reverse proxy, make only `/ws`
public: `/publish` and `/health` are for the machine it runs on. In nginx, inside `http`:

```nginx
map $http_upgrade $connection_upgrade { default upgrade; '' close; }

server {
  # listen, server_name, certificates …
  location = /ws {
    proxy_pass http://127.0.0.1:8080;
    proxy_http_version 1.1;
    proxy_set_header Upgrade $http_upgrade;
    proxy_set_header Connection $connection_upgrade;
  }
}
```

nginx takes two connections per client, so check `worker_connections` and `worker_rlimit_nofile` before a big party.

## Development

The tools (Rust, just, cargo-deny, Node, pnpm, k6) come from the Nix dev shell: `nix develop`, or direnv. Without Nix,
install them yourself. `just --list` shows every recipe; these matter most:

```bash
just check                                # everything CI checks, apart from the image
just image-check                          # build the image, run the contract tests against it, locked down, and restart it
just contract ws://localhost:8080/ws      # the contract tests against any running bridge
just load ws://localhost:8080/ws          # 1,000 people in 100 rooms
```

| Where | What |
|---|---|
| `src/protocol.rs` | The wire format |
| `src/broker.rs` | The topics: numbering, members, and a tokio broadcast channel each |
| `src/states.rs`, `src/store.rs` | The rooms' latest states, and saving them |
| `src/connection.rs` | One WebSocket, from the upgrade to the close |
| `src/http.rs`, `src/config.rs`, `src/clock.rs`, `src/main.rs` | Routes and shutdown, settings, the time, the program |
| `client/` | The TypeScript client, tested against this bridge |

Dependabot's updates, except majors, merge by themselves once CI's `build` passes. To release the client, change the
version in `client/package.json`: a workflow then tags the built package `vX.Y.Z`. The tags are only for the client;
the bridge is deployed from `master`.
