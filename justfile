# https://github.com/casey/just. `just --list` shows every recipe. Run them in the Nix dev shell (direnv).

container := env("CONTAINER", "podman")

# The commit the image is built from, for `/health`.
commit := `git rev-parse --short=12 HEAD 2>/dev/null || echo unknown`

# Same as `just check`.
default: check

# Everything CI checks, apart from the image.
check: rust client

# Format check, lints, tests, and the dependencies' licences and advisories.
rust:
    cargo fmt --check
    cargo clippy --all-targets --locked -- -D warnings
    cargo test --locked
    cargo deny check

# The client's checks, against the bridge in this checkout.
client: install
    pnpm -C client run lint
    pnpm -C client run typecheck
    pnpm -C client run test
    pnpm -C client run build

# The client's dependencies, as locked.
install:
    pnpm -C client install --frozen-lockfile

# Format everything.
fmt: install
    cargo fmt
    pnpm -C client run format

# Run the bridge on localhost, port 8080.
dev *args:
    cargo run -- --host 127.0.0.1 {{args}}

# Test what clients rely on against a running bridge, e.g. `just contract ws://localhost:8080/ws`.
contract url: install
    BRIDGE_URL={{quote(url)}} cargo test --locked --test bridge contract::
    BRIDGE_URL={{quote(url)}} pnpm -C client run test

# 1,000 people in 100 rooms, against a running bridge (needs k6). Restart the bridge meanwhile to see them come back.
load url *args:
    k6 run --env BRIDGE_URL={{quote(url)}} {{args}} tests/load.js

# Build the image.
image:
    {{container}} build --format docker --build-arg BRIDGE_COMMIT={{commit}} -t localhost/event-bridge .

# Build the image, start it as the systemd unit does, run the contract tests against it, and restart it.
image-check: image
    #!/usr/bin/env bash
    set -euo pipefail
    name="event-bridge-check-$$"
    cleanup() {
        {{container}} rm --force "$name" >/dev/null 2>&1 || true
        {{container}} volume rm "$name" >/dev/null 2>&1 || true
    }
    trap cleanup EXIT
    start() {
        {{container}} run -d --name "$name" --read-only --read-only-tmpfs=false --cap-drop all --security-opt no-new-privileges --memory 1g \
            --publish 127.0.0.1::8080 --volume "$name:/data" --env BRIDGE_STATE_FILE=/data/state.redb localhost/event-bridge >/dev/null
        for _ in {1..20}; do
            if {{container}} exec "$name" /event-bridge health 2>/dev/null; then return; fi
            sleep 0.5
        done
        {{container}} logs "$name"; echo "error: not healthy" >&2; exit 1
    }
    stop() {
        # Podman kills it after 10 seconds, and then the exit code isn't 0.
        {{container}} stop "$name" >/dev/null
        {{container}} logs "$name"
        [[ $({{container}} inspect --format '{{ "{{.State.ExitCode}}" }}' "$name") == 0 ]] || { echo "error: didn't stop by itself" >&2; exit 1; }
    }
    start
    address=$({{container}} port "$name" 8080)
    just contract "ws://$address/ws"
    curl --fail --silent --show-error --output /dev/null "http://$address/publish" \
        --data '{"op":"publish","topic":"image-check","data":{"round":1},"state":true}'
    stop
    {{container}} rm "$name" >/dev/null
    start
    [[ $({{container}} exec "$name" /event-bridge states image-check) == '{"round":1}' ]] || { echo "error: the state is gone" >&2; exit 1; }
    stop
