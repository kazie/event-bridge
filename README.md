# event-bridge

A small WebSocket pub/sub bridge for web apps without a backend of their own, such as party games on a static site.
Clients subscribe to topics, and whatever is published to a topic reaches all of its subscribers, numbered and in one
order. Nothing is stored, and there are no accounts: anyone who can reach the bridge can use any topic, so an app that
needs privacy puts something unguessable in the topic's name, like a room code.

It is written in Rust with [axum](https://github.com/tokio-rs/axum) and [tokio](https://tokio.rs), and comes with a
[TypeScript client](client/README.md):

```ts
import { BridgeClient } from '@kazie/event-bridge-client'

const bridge = new BridgeClient('wss://bridge.example.com/ws')
bridge.subscribe('my-game/ABCDE', (data, seq) => console.log(seq, data))
bridge.publish('my-game/ABCDE', { type: 'buzz', player: 'Ada' })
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
```

Bridge → client:

```json
{"op": "message", "topic": "my-game/ABCDE", "seq": 42, "data": {"any": "json"}}
{"op": "error",   "message": "Invalid topic"}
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
  already have subscribers.
- **Slow clients:** a slow client never delays anyone else. One that falls more than 1024 messages behind on a topic,
  or needs more than 60 seconds to accept one, is disconnected with close code 1013 (try again later).
- **Dead clients:** the bridge pings every connection every 15 seconds and drops it (1011) if no pong arrives within
  60 seconds. Browsers answer by themselves, but some libraries only do so while the program is reading, so keep
  reading even if you only publish, or use `POST /publish`.
- **Message size:** a message over 1 MiB (`--max-message-bytes`) is not published, and the bridge closes the connection
  (1009).
- Delivery is fire-and-forget; nothing is stored for subscribers that connect later.

### `POST /publish`

Publishes without holding a WebSocket open. The body is the same `publish` frame used over the WebSocket.
Responds `202 Accepted` with `{"op":"published","topic":"…","seq":42}`, or `400 Bad Request` if the body is not a
valid publish frame or the topic is invalid, or `413 Payload Too Large` if it is over `--max-message-bytes`.

```bash
curl localhost:8080/publish -d '{"op":"publish","topic":"my-game/ABCDE","data":{"type":"pause"}}'
```

### `GET /health`

`{"status":"ok","version":"1.0.0","commit":"0123456789ab","connections":3,"topics":2}`, where `topics` are those with a
subscriber.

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

It logs to stderr, as JSON unless that is a terminal; `RUST_LOG` picks what (default `info`). Topics are never logged,
since they may hold room codes. `event-bridge health` asks the running bridge whether it is well, for a container's
health check.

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
just image-check                          # build the image and run the contract tests against it, locked down
just contract ws://localhost:8080/ws      # the contract tests against any running bridge
just load ws://localhost:8080/ws          # 1,000 people in 100 rooms
```

| Where | What |
|---|---|
| `src/protocol.rs` | The wire format |
| `src/broker.rs` | The topics: numbering, and a tokio broadcast channel each |
| `src/connection.rs` | One WebSocket, from the upgrade to the close |
| `src/http.rs`, `src/config.rs`, `src/main.rs` | Routes and shutdown, settings, the program |
| `client/` | The TypeScript client, tested against this bridge |

Dependabot's updates, except majors, merge by themselves once CI's `build` passes. To release the client, change the
version in `client/package.json`: a workflow then tags the built package `vX.Y.Z`. The tags are only for the client;
the bridge is deployed from `master`.
