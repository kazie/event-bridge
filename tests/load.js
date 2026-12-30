// `just load ws://localhost:8080/ws`: rooms full of people who all publish once a second, as a k6 script. When the
// bridge is restarted meanwhile, everybody has to come back. With `--env ROOMS=yes` they join, and what they publish is
// the room's state.
import { check } from 'k6'
import { Counter, Rate, Trend } from 'k6/metrics'
import { WebSocket } from 'k6/websockets'

const PEOPLE = Number(__ENV.PEOPLE || 1000)
const ROOM_SIZE = 10
const ROOMS = __ENV.ROOMS === 'yes'
const SECONDS = Number(__ENV.SECONDS || 30)
const RAMP_UP_SECONDS = 5

const delivery = new Trend('delivery', true) // from publishing until a subscriber has it
const reconnect = new Trend('reconnect', true) // from losing the connection until it is back
const inOrder = new Rate('in_order')
const published = new Counter('messages_published')
const lost = new Counter('connections_lost')

export const options = {
  summaryTrendStats: ['med', 'p(95)', 'p(99)', 'max'],
  scenarios: {
    people: {
      executor: 'per-vu-iterations',
      vus: PEOPLE,
      iterations: 1,
      maxDuration: `${SECONDS + 30}s`,
    },
  },
  thresholds: {
    delivery: ['p(99)<100'],
    in_order: ['rate==1'],
    reconnect: ['max<10000'],
    checks: ['rate==1'],
  },
}

export function setup() {
  return { run: Date.now() }
}

export default function ({ run }) {
  const topic = `load/${run}/${Math.floor((__VU - 1) / ROOM_SIZE)}`
  let socket
  let retry
  let lostAt = 0
  let finished = false

  const connect = () => {
    let lastSeq = 0
    socket = new WebSocket(__ENV.BRIDGE_URL)
    socket.onopen = () => {
      if (lostAt) reconnect.add(Date.now() - lostAt)
      lostAt = 0
      const join = { op: 'join', topic, id: `${__VU}`, info: { name: `Player ${__VU}` } }
      socket.send(JSON.stringify(ROOMS ? join : { op: 'subscribe', topic }))
    }
    socket.onmessage = ({ data }) => {
      const frame = JSON.parse(data)
      if (frame.op !== 'message') return
      delivery.add(Date.now() - frame.data.at)
      inOrder.add(lastSeq === 0 || frame.seq === lastSeq + 1)
      lastSeq = frame.seq
    }
    socket.onerror = () => {}
    socket.onclose = () => {
      if (finished) return
      if (!lostAt) {
        lostAt = Date.now()
        lost.add(1)
      }
      // As the client does.
      retry = setTimeout(connect, 500 + Math.random() * 1000)
    }
  }

  setTimeout(connect, Math.random() * RAMP_UP_SECONDS * 1000)
  const publishing = setInterval(() => {
    if (!socket || socket.readyState !== 1) return
    // About as large as a game's state.
    const data = { at: Date.now(), state: 'x'.repeat(500) }
    socket.send(JSON.stringify({ op: 'publish', topic, data, state: ROOMS }))
    published.add(1)
  }, 1000)
  setTimeout(() => {
    finished = true
    clearInterval(publishing)
    clearTimeout(retry)
    check(socket, { 'connected at the end': ({ readyState }) => readyState === 1 })
    socket.close()
  }, SECONDS * 1000)
}
