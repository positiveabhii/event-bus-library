import path from 'node:path'
import { EventBus } from '../dist/index.js'
import { IpcServer, IpcClient } from '../dist/index.js'

function rps(n, ms) {
  return Math.round((n / ms) * 1000)
}

async function flushMicrotasks(times = 10) {
  for (let i = 0; i < times; i++) {
    await new Promise((r) => queueMicrotask(r))
  }
}

async function benchInProcess() {
  const bus = new EventBus()
  let delivered = 0

  bus.subscribe('bench', () => {
    delivered++
  })

  const payload = Buffer.from('x'.repeat(64))
  const n = 200_000

  // warmup
  for (let i = 0; i < 1000; i++) bus.publish('bench', payload)
  await flushMicrotasks(20)
  delivered = 0

  const t0 = performance.now()
  for (let i = 0; i < n; i++) bus.publish('bench', payload)
  const publishMs = performance.now() - t0

  // wait until handlers catch up (or give up)
  const waitStart = performance.now()
  while (delivered < n && performance.now() - waitStart < 30_000) {
    await flushMicrotasks(50)
    await new Promise((r) => setImmediate(r))
  }
  const totalMs = performance.now() - t0

  console.log('\n== in-process ==')
  console.log(`publishes:     ${n}`)
  console.log(`delivered:     ${delivered}`)
  console.log(`publish RPS:   ${rps(n, publishMs)}  (call publish() only)`)
  console.log(`delivered RPS: ${rps(delivered, totalMs)}  (until handlers finish)`)
  console.log(`publish ms:    ${publishMs.toFixed(1)}`)
  console.log(`total ms:      ${totalMs.toFixed(1)}`)
}

async function benchIpc() {
  const sock = path.join(process.cwd(), `.bench-${process.pid}.sock`)
  const server = new IpcServer(sock)
  await server.listen()

  const subClient = await IpcClient.connect(sock)
  const pubClient = await IpcClient.connect(sock)

  let delivered = 0
  await subClient.subscribe('bench', () => {
    delivered++
  })

  // give the subscribe roundtrip a moment
  await new Promise((r) => setTimeout(r, 20))

  const payload = Buffer.from('x'.repeat(64))
  const n = 20_000

  for (let i = 0; i < 200; i++) pubClient.publish('bench', payload)
  await new Promise((r) => setTimeout(r, 100))
  delivered = 0

  const t0 = performance.now()
  for (let i = 0; i < n; i++) pubClient.publish('bench', payload)
  const publishMs = performance.now() - t0

  const waitStart = performance.now()
  while (delivered < n && performance.now() - waitStart < 60_000) {
    await new Promise((r) => setTimeout(r, 10))
  }
  const totalMs = performance.now() - t0

  console.log('\n== ipc (unix socket) ==')
  console.log(`publishes:     ${n}`)
  console.log(`delivered:     ${delivered}`)
  console.log(`publish RPS:   ${rps(n, publishMs)}  (client.publish only)`)
  console.log(`delivered RPS: ${rps(delivered, totalMs)}  (until subscriber got them)`)
  console.log(`publish ms:    ${publishMs.toFixed(1)}`)
  console.log(`total ms:      ${totalMs.toFixed(1)}`)

  pubClient.close()
  subClient.close()
  await server.close()
}

console.log('event-bus bench')
console.log('note: numbers vary by machine / load. two metrics matter:')
console.log('  publish RPS  = how fast we can call publish')
console.log('  delivered RPS = how fast events actually get handled')

await benchInProcess()
await benchIpc()
console.log('\ndone')
