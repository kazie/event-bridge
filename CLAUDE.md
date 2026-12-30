# event-bridge

A WebSocket pub/sub bridge in Rust and its TypeScript client (`client/`). `README.md` has the API and the layout.

- The README's API section is a contract. Several live sites, each with its own hand-written client, depend on it down to
  the error texts, and can't be updated together with the bridge. Add to it; don't change what is there.
  `tests/bridge/contract.rs` checks it over the wire, so it also runs against a deployed bridge (`just contract <url>`).
- The one guarantee everything rests on: a topic's messages are numbered and delivered in the same order. A game decides
  who buzzed first by `seq`. In `broker.rs`, numbering and sending stay under one lock. A room's state and members change
  under it too, and go through the same channel, so that a `room` frame and what follows it fit together.
- The states' file is a copy of the broker's memory. Nothing waits for the disk, and no problem with it stops the bridge.
- `master` is deployed every night, and a restart disconnects everyone who is playing.
- Never log topics: they contain room codes. No host names of real servers in this repository either; it is public.
- The client's `MemoryHub` must behave like the real bridge. `client/test/behaviour.test.ts` runs the same tests on both.
- Checks: `just check`, and `just image-check` after touching the Dockerfile or how the bridge starts and stops.
