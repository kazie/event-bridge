import { type ChildProcess, spawn } from 'node:child_process'
import { once } from 'node:events'
import { type AddressInfo, connect, createServer, type Server, type Socket } from 'node:net'
import { fileURLToPath } from 'node:url'
import { expect, vi } from 'vitest'
import type { Bridge, Room } from '../src/index.ts'

const REPOSITORY = fileURLToPath(new URL('../..', import.meta.url))

/** The real bridge, which a test can stop and start again. */
export class TestBridge {
  private process?: ChildProcess

  private constructor(
    readonly port: number,
    private readonly args: string[],
  ) {}

  static async create(...args: string[]): Promise<TestBridge> {
    return new TestBridge(await freePort(), args)
  }

  get url(): string {
    return `ws://127.0.0.1:${this.port}/ws`
  }

  /** Returns once the bridge accepts connections. */
  async start(): Promise<void> {
    // cargo replaces itself with the bridge, so stopping this process stops the bridge.
    const args = [
      'run',
      '--quiet',
      '--locked',
      '--',
      '--host',
      '127.0.0.1',
      '--port',
      `${this.port}`,
      ...this.args,
    ]
    const process = spawn('cargo', args, { cwd: REPOSITORY, stdio: ['ignore', 'ignore', 'pipe'] })
    this.process = process
    let log = ''
    await new Promise<void>((resolve, reject) => {
      process.on('error', reject)
      process.on('exit', () => reject(new Error(`the bridge didn't start: ${log}`)))
      process.stderr.on('data', (chunk) => {
        log += chunk
        if (log.includes('"listening"')) resolve()
      })
    })
  }

  async stop(): Promise<void> {
    if (!this.process || this.process.exitCode !== null) return
    const exit = once(this.process, 'exit')
    this.process.kill('SIGTERM')
    await exit
  }
}

/** A network between a client and the bridge that can be down, or lose everything without telling either. */
export class TestNetwork {
  private readonly sockets: Socket[] = []
  private readonly lose: (() => void)[] = []
  private isDown = false

  private constructor(private readonly server: Server) {}

  static async create(bridge: TestBridge): Promise<TestNetwork> {
    const network = new TestNetwork(createServer())
    network.server.on('connection', (near) => {
      if (network.isDown) return near.destroy()
      const far = connect(bridge.port, '127.0.0.1')
      // Only the connections there are now: new ones work.
      let isLost = false
      network.lose.push(() => (isLost = true))
      for (const [from, to] of [
        [near, far],
        [far, near],
      ] as const) {
        network.sockets.push(from)
        from.on('data', (data) => isLost || to.write(data))
        from.on('close', () => isLost || to.destroy())
        from.on('error', () => {})
      }
    })
    network.server.listen(0, '127.0.0.1')
    await once(network.server, 'listening')
    return network
  }

  get url(): string {
    return `ws://127.0.0.1:${(this.server.address() as AddressInfo).port}/ws`
  }

  /** The connections that are open now stay open, but nothing gets through any more. */
  goSilent(): void {
    for (const lose of this.lose) lose()
  }

  /** Every connection is lost, and there are no new ones until `goUp()`. */
  goDown(): void {
    this.isDown = true
    for (const socket of this.sockets) socket.destroy()
  }

  goUp(): void {
    this.isDown = false
  }

  close(): void {
    this.server.close()
    this.goDown()
  }
}

async function freePort(): Promise<number> {
  const server = createServer().listen(0, '127.0.0.1')
  await once(server, 'listening')
  const { port } = server.address() as AddressInfo
  server.close()
  await once(server, 'close')
  return port
}

/** Node has no page, so this stands in for one until `vi.unstubAllGlobals()`. */
export function stubPage(visibilityState: DocumentVisibilityState) {
  const page = Object.assign(new EventTarget(), { visibilityState })
  vi.stubGlobal('window', page)
  vi.stubGlobal('document', page)
  return page
}

/** As after sleep: the clock is `ms` ahead of the real one, and nothing else ran. Until `vi.restoreAllMocks()`. */
export function setClockForward(ms: number): void {
  vi.spyOn(Date, 'now').mockReturnValue(performance.timeOrigin + performance.now() + ms)
}

/** A topic that no other test, and no earlier run, has used: a bridge counts for as long as it runs. */
export function uniqueTopic(): string {
  return `test/client/${crypto.randomUUID()}`
}

export async function opened(bridge: Bridge): Promise<void> {
  if (bridge.status === 'open') return
  await new Promise<void>((resolve) => {
    const off = bridge.onStatus((status) => {
      if (status !== 'open') return
      off()
      resolve()
    })
  })
}

export async function lost(bridge: Bridge): Promise<void> {
  await vi.waitFor(() => expect(bridge.status).toBe('connecting'), { timeout: 3000 })
}

/** Returns once the bridge has handled everything this client sent, and the client everything sent to it by then. */
export async function settled(bridge: Bridge): Promise<void> {
  await opened(bridge)
  // Twice: topics have no order between them, so the first time may overtake what another topic has waiting. That has
  // long been sent by the time the bridge hears from us again.
  for (let i = 0; i < 2; i++) {
    const topic = uniqueTopic()
    await new Promise<void>((resolve) => {
      const off = bridge.subscribe(topic, () => {
        off()
        resolve()
      })
      bridge.publish(topic, 'settled')
    })
  }
}

/** Returns once `room` is as the bridge says. */
export async function entered(room: Room): Promise<void> {
  if (room.ready) return
  await new Promise<void>((resolve) => {
    const off = room.onChange(() => {
      if (!room.ready) return
      off()
      resolve()
    })
  })
}
