import { type ChildProcess, spawn } from 'node:child_process'
import { once } from 'node:events'
import { createServer } from 'node:net'
import { fileURLToPath } from 'node:url'
import type { Bridge } from '../src/index.ts'

const REPOSITORY = fileURLToPath(new URL('../..', import.meta.url))

/** The real bridge, which a test can stop and start again. */
export class TestBridge {
  private process?: ChildProcess

  private constructor(private readonly port: number) {}

  static async create(): Promise<TestBridge> {
    return new TestBridge(await freePort())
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

async function freePort(): Promise<number> {
  const server = createServer().listen(0, '127.0.0.1')
  await once(server, 'listening')
  const { port } = server.address() as { port: number }
  server.close()
  await once(server, 'close')
  return port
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

/** Returns once the bridge has handled everything this client sent, and the client everything sent to it by then. */
export async function settled(bridge: Bridge): Promise<void> {
  await opened(bridge)
  const topic = uniqueTopic()
  await new Promise<void>((resolve) => {
    const off = bridge.subscribe(topic, () => {
      off()
      resolve()
    })
    bridge.publish(topic, 'settled')
  })
}
