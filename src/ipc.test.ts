import { describe, it, expect, afterEach } from 'vitest'
import path from 'node:path'
import { IpcServer, IpcClient } from './ipc.js'

function sockPath() {
  // keep sockets inside the project so local / CI sandboxes can create them
  return path.join(
    process.cwd(),
    `.event-bus-${process.pid}-${Date.now()}-${Math.random().toString(16).slice(2)}.sock`,
  )
}

function waitFor(check: () => boolean, timeoutMs = 1000): Promise<void> {
  const start = Date.now()
  return new Promise((resolve, reject) => {
    const tick = () => {
      if (check()) return resolve()
      if (Date.now() - start > timeoutMs) return reject(new Error('timeout'))
      setTimeout(tick, 5)
    }
    tick()
  })
}

describe('ipc', () => {
  let server: IpcServer | null = null
  const clients: IpcClient[] = []

  afterEach(async () => {
    for (const c of clients) c.close()
    clients.length = 0
    if (server) {
      await server.close()
      server = null
    }
  })

  it('delivers from one client to another', async () => {
    server = new IpcServer(sockPath())
    await server.listen()

    const a = await IpcClient.connect(server.path)
    const b = await IpcClient.connect(server.path)
    clients.push(a, b)

    let got: string | null = null
    await a.subscribe('orders', (_t, payload) => {
      got = payload.toString()
    })

    b.publish('orders', 'order-1')
    await waitFor(() => got === 'order-1')

    expect(got).toBe('order-1')
  })

  it('unsubscribe stops ipc delivery', async () => {
    server = new IpcServer(sockPath())
    await server.listen()

    const a = await IpcClient.connect(server.path)
    const b = await IpcClient.connect(server.path)
    clients.push(a, b)

    let hits = 0
    const sub = await a.subscribe('t', () => {
      hits++
    })

    b.publish('t', '1')
    await waitFor(() => hits === 1)

    await a.unsubscribe(sub.id)
    b.publish('t', '2')
    await new Promise((r) => setTimeout(r, 50))

    expect(hits).toBe(1)
  })

  it('server-side bus publish reaches ipc subscribers', async () => {
    server = new IpcServer(sockPath())
    await server.listen()

    const a = await IpcClient.connect(server.path)
    clients.push(a)

    let got = ''
    await a.subscribe('local', (_t, payload) => {
      got = payload.toString()
    })

    server.bus.publish('local', 'from-server')
    await waitFor(() => got === 'from-server')

    expect(got).toBe('from-server')
  })
})
