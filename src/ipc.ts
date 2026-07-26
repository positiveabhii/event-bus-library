import net from 'node:net'
import fs from 'node:fs'
import { EventBus } from './bus.js'
import type { EventHandler, Subscription } from './bus.js'

type InMsg =
  | { op: 'subscribe'; topic: string; reqId: number }
  | { op: 'unsubscribe'; subId: number; reqId: number }
  | { op: 'publish'; topic: string; payload: string }

type OutMsg =
  | { op: 'subscribed'; reqId: number; subId: number }
  | { op: 'unsubscribed'; reqId: number }
  | { op: 'event'; topic: string; payload: string; subId: number }
  | { op: 'error'; reqId?: number; message: string }

function toBuf(payload: Buffer | Uint8Array | string): Buffer {
  if (Buffer.isBuffer(payload)) return payload
  return Buffer.from(payload as Uint8Array | string)
}

function encode(payload: Buffer | Uint8Array | string): string {
  return toBuf(payload).toString('base64')
}

function decode(b64: string): Buffer {
  return Buffer.from(b64, 'base64')
}

function send(socket: net.Socket, msg: OutMsg | InMsg): void {
  if (socket.destroyed) return
  socket.write(JSON.stringify(msg) + '\n')
}

function attachReader(socket: net.Socket, onLine: (line: string) => void): void {
  let buf = ''
  socket.on('data', (chunk) => {
    buf += chunk.toString('utf8')
    let i: number
    while ((i = buf.indexOf('\n')) !== -1) {
      const line = buf.slice(0, i)
      buf = buf.slice(i + 1)
      if (line.trim()) onLine(line)
    }
  })
}

/** hosts the in-process bus and serves it over a unix socket */
export class IpcServer {
  readonly path: string
  readonly bus = new EventBus()
  private server: net.Server | null = null

  constructor(path: string) {
    this.path = path
  }

  async listen(): Promise<void> {
    try {
      fs.unlinkSync(this.path)
    } catch {
      // nothing there, fine
    }

    this.server = net.createServer((socket) => this.handleConn(socket))

    await new Promise<void>((resolve, reject) => {
      this.server!.once('error', reject)
      this.server!.listen(this.path, () => resolve())
    })
  }

  private handleConn(socket: net.Socket): void {
    const local = new Map<number, Subscription>()

    attachReader(socket, (line) => {
      let msg: InMsg
      try {
        msg = JSON.parse(line) as InMsg
      } catch {
        send(socket, { op: 'error', message: 'bad json' })
        return
      }

      try {
        this.onMessage(socket, msg, local)
      } catch (err) {
        const message = err instanceof Error ? err.message : String(err)
        send(socket, { op: 'error', reqId: (msg as { reqId?: number }).reqId, message })
      }
    })

    const cleanup = () => {
      for (const sub of local.values()) sub.unsubscribe()
      local.clear()
    }
    socket.on('close', cleanup)
    socket.on('error', () => {
      // client gone, cleanup runs on close
    })
  }

  private onMessage(
    socket: net.Socket,
    msg: InMsg,
    local: Map<number, Subscription>,
  ): void {
    if (msg.op === 'subscribe') {
      const sub = this.bus.subscribe(msg.topic, (topic, payload) => {
        send(socket, {
          op: 'event',
          topic,
          payload: encode(payload),
          subId: sub.id,
        })
      })
      local.set(sub.id, sub)
      send(socket, { op: 'subscribed', reqId: msg.reqId, subId: sub.id })
      return
    }

    if (msg.op === 'unsubscribe') {
      const sub = local.get(msg.subId)
      if (sub) {
        sub.unsubscribe()
        local.delete(msg.subId)
      }
      send(socket, { op: 'unsubscribed', reqId: msg.reqId })
      return
    }

    if (msg.op === 'publish') {
      this.bus.publish(msg.topic, decode(msg.payload))
      return
    }

    send(socket, { op: 'error', message: 'unknown op' })
  }

  async close(): Promise<void> {
    const server = this.server
    this.server = null
    if (!server) return

    await new Promise<void>((resolve) => {
      server.close(() => resolve())
    })

    try {
      fs.unlinkSync(this.path)
    } catch {
      // already gone
    }
  }
}

/** talks to an IpcServer over the unix socket */
export class IpcClient {
  private socket: net.Socket | null = null
  private nextReq = 1
  private pending = new Map<
    number,
    { resolve: (v: number) => void; reject: (e: Error) => void }
  >()
  private handlers = new Map<number, EventHandler>()

  static async connect(path: string): Promise<IpcClient> {
    const client = new IpcClient()
    await client.open(path)
    return client
  }

  private open(path: string): Promise<void> {
    return new Promise((resolve, reject) => {
      const socket = net.createConnection(path, () => {
        this.socket = socket
        resolve()
      })

      socket.once('error', reject)

      attachReader(socket, (line) => this.onLine(line))

      socket.on('close', () => {
        this.socket = null
        for (const [, p] of this.pending) {
          p.reject(new Error('connection closed'))
        }
        this.pending.clear()
        this.handlers.clear()
      })
    })
  }

  private onLine(line: string): void {
    let msg: OutMsg
    try {
      msg = JSON.parse(line) as OutMsg
    } catch {
      return
    }

    if (msg.op === 'subscribed') {
      this.pending.get(msg.reqId)?.resolve(msg.subId)
      this.pending.delete(msg.reqId)
      return
    }

    if (msg.op === 'unsubscribed') {
      this.pending.get(msg.reqId)?.resolve(0)
      this.pending.delete(msg.reqId)
      return
    }

    if (msg.op === 'event') {
      const handler = this.handlers.get(msg.subId)
      if (!handler) return
      try {
        handler(msg.topic, decode(msg.payload))
      } catch (err) {
        console.error(`ipc client handler error on "${msg.topic}":`, err)
      }
      return
    }

    if (msg.op === 'error') {
      if (msg.reqId !== undefined && this.pending.has(msg.reqId)) {
        this.pending.get(msg.reqId)!.reject(new Error(msg.message))
        this.pending.delete(msg.reqId)
      }
    }
  }

  private request(msg: InMsg & { reqId: number }): Promise<number> {
    if (!this.socket) return Promise.reject(new Error('not connected'))

    return new Promise((resolve, reject) => {
      this.pending.set(msg.reqId, { resolve, reject })
      send(this.socket!, msg)
    })
  }

  async subscribe(topic: string, handler: EventHandler): Promise<Subscription> {
    const reqId = this.nextReq++
    const subId = await this.request({ op: 'subscribe', topic, reqId })
    this.handlers.set(subId, handler)

    return {
      id: subId,
      topic,
      unsubscribe: () => {
        void this.unsubscribe(subId)
      },
    }
  }

  async unsubscribe(subId: number): Promise<void> {
    this.handlers.delete(subId)
    const reqId = this.nextReq++
    await this.request({ op: 'unsubscribe', subId, reqId })
  }

  publish(topic: string, payload: Buffer | Uint8Array | string): void {
    if (!this.socket) throw new Error('not connected')
    send(this.socket, {
      op: 'publish',
      topic,
      payload: encode(payload),
    })
  }

  close(): void {
    this.socket?.destroy()
    this.socket = null
  }
}
