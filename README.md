# Event Bus

Simple event bus library for same-machine IPC. Processes on one host can publish and subscribe to events without Kafka / Redis / HTTP / a database.

This is not meant to be a production messaging system. Goal is a clean concurrent library with clear behaviour.

---

## What it does

- subscribe to a topic
- publish an event on a topic
- unsubscribe

Multiple publishers and subscribers can run at the same time. Safe to use from multiple threads / processes.

---

## Assumptions

1. All processes using the bus are on the **same machine** (same OS boundary). No cross-network stuff.
2. Publishing happens a lot. Subscribe / unsubscribe happens rarely (~5-10% of traffic is mutation, rest is publish).
3. Topics are plain strings. Payload is bytes (caller decides encoding — json, protobuf, whatever).
4. We dont try to survive process crashes mid-delivery in a fancy way. If a subscriber dies, its gone.
5. Ordering: events on the **same topic** from a **single publisher** stay in order. Across publishers / topics — no ordering promise.
6. Delivery is **at-most-once** for now. If a subscriber is slow or gone, we may drop rather than block forever.
7. Bus lives under a well known path (e.g. unix socket / shared mem name). First process that starts can create it; others attach.
8. One bus instance per "namespace" / name. Keep it simple — no multi-tenant routing.

---

## Definitions

| term             | meaning                                                         |
| ---------------- | --------------------------------------------------------------- |
| **bus**          | the shared thing processes talk through                         |
| **topic**        | named channel, like `"user.created"`                            |
| **event**        | topic + payload (+ maybe a small header)                        |
| **publisher**    | process / thread that calls `publish`                           |
| **subscriber**   | process / thread that registered a callback / queue for a topic |
| **subscription** | the handle you get back from subscribe; used to unsubscribe     |

---

## Design overview

Hot path is publish. Cold path is subscribe/unsubscribe.

So we optimise for lots of concurrent publishes reading a mostly-stable list of subscribers, and pay a bit more when someone joins or leaves.

Rough idea:

```
Publisher(s) ──► Bus (router) ──► Subscriber queues / callbacks
                     ▲
                     │
              subscribe / unsubscribe
              (infrequent, locks ok here)
```

### Concurrency model (short version)

- Subscriber list per topic is treated as **mostly immutable**.
- On subscribe/unsubscribe we build a new list (or swap a pointer) and publish keeps reading the old/current snapshot.
- That way publish doesnt fight with every subscription change under a big lock.
- Actual handoff to a subscriber is via a queue / socket write so publishers dont run subscriber code directly (avoids deadlocks / slow handlers blocking everyone).

Exact primitives depend on language (atomics, RW lock, RCU-ish copy-on-write, etc). Documented more in code comments.

### IPC

Same machine only. Preferred approach:

- **Unix domain socket** (or named pipe on windows if we get there) as the control + data path between processes
  - or shared memory ring buffer if we chase the 1M+ rps path harder

In-process use can skip IPC and just hit the in-memory router directly. Same API either way.

---

## Flow

### Publish

1. caller calls `publish(topic, payload)`
2. bus looks up current subscriber snapshot for that topic
3. for each subscriber, enqueue / write the event
4. return (does not wait for handlers to finish)

### Subscribe

1. caller calls `subscribe(topic, handler)` or gets a receive channel
2. bus adds them to the topic’s subscriber set (copy-on-write / swap)
3. returns a subscription id / handle
4. later events on that topic get delivered to them

### Unsubscribe

1. caller passes the handle
2. bus removes them from the set (again, swap new list)
3. in-flight events already queued may still arrive once — that’s fine / expected

```
  [App A]                 [Bus]                  [App B]
     |                      |                       |
     |---- subscribe ------>|                       |
     |<--- handle ----------|                       |
     |                      |<---- publish ---------|
     |<--- event -----------|                       |
     |---- unsubscribe ---->|                       |
```

---

## Guarantees (what we promise)

- concurrent publish + subscribe is race-free on our data structures (no torn lists, no use-after-free of handlers we still own)
- subscribe after a publish does **not** get that past event (no replay)
- unsubscribe stops **future** deliveries; one leftover in-flight event is possible
- same-publisher, same-topic ordering as noted above
- no durability. restart = empty bus

## What we dont promise

- exactly-once delivery
- cross-machine / network transport
- persistence
- backpressure that never drops (slow consumer may miss events — see limitations)
- fancy filtering beyond topic match

---

## Implementation notes

Language: **TypeScript / Node.js** (no runtime deps).

Layout:

- `src/bus.ts` — in-process EventBus (copy-on-write subscriber lists)
- `src/ipc.ts` — unix socket server + client (newline JSON, payload as base64)
- `src/index.ts` — public exports
- `src/*.test.ts` — vitest

IPC is just a thin transport over the same in-process bus. One process runs `IpcServer`, others connect with `IpcClient`.

Keep deps minimal. No external broker.

---

## Setup

Need Node 18+ (20/22 is fine).

```bash
git clone https://github.com/positiveabhii/event-bus-library
cd event-bus-library
npm install
```

Build the library:

```bash
npm run build
```

That compiles `src/` → `dist/`.

Optional:

```bash
npm run lint
npm run format
```

---

## Usage

### In-process

```ts
import { EventBus } from 'event-bus-library'

const bus = new EventBus()

const sub = bus.subscribe('orders', (topic, payload) => {
  console.log(topic, payload.toString())
})

bus.publish('orders', Buffer.from('{"id":1}'))
// or just a string:
bus.publish('orders', '{"id":1}')

sub.unsubscribe()
```

### Across processes (same machine)

Terminal / process A — start the server:

```ts
import { IpcServer } from 'event-bus-library'

const server = new IpcServer('/tmp/my-event-bus.sock')
await server.listen()
console.log('bus listening on', server.path)
```

Process B — subscribe:

```ts
import { IpcClient } from 'event-bus-library'

const client = await IpcClient.connect('/tmp/my-event-bus.sock')

await client.subscribe('orders', (_topic, payload) => {
  console.log('got', payload.toString())
})
```

Process C — publish:

```ts
import { IpcClient } from 'event-bus-library'

const client = await IpcClient.connect('/tmp/my-event-bus.sock')
client.publish('orders', '{"id":1}')
```

Socket path is just a file path on disk (unix domain socket). Pick something under `/tmp` for local runs.

---

## How to run tests

```bash
npm test
```

That runs vitest over `src/**/*.test.ts` (in-process bus + ipc smoke tests).

Watch mode if you want:

```bash
npx vitest
```

---

## Benchmark (how many RPS?)

Dont guess — measure on your machine:

```bash
npm run bench
```

It prints two numbers for each mode:

- **publish RPS** — how fast we can call `publish()` (can look huge if we’re just queueing)
- **delivered RPS** — how fast events actually reach the subscriber (this is the honest one)

Example on one mac (yours will differ):

| mode | publish RPS | delivered RPS |
|------|-------------|-----------------|
| in-process | ~2M | ~1.7M |
| ipc unix socket | high (buffered writes) | ~150k |

So: in-process can clear the “1M design target” on a laptop; cross-process IPC is lower because of socket + JSON framing. If you needed ipc closer to 1M you’d move to shared memory / binary frames — out of scope for the simple version.

---

## Known limitations / tradeoffs

- at-most-once + possible drops under load = simple, but not for money-moving workflows
- IPC adds latency vs pure in-process; shared memory would be faster but harder to get right
- no replay / history — subscribers only see events after they join
- subscription changes are correct but not free; we assumed they’re rare so that’s ok
- we designed for high publish RPS (snapshot lists), but this Node impl wont magically hit 1M cross-process; numbers depend on machine / payload size
- unix sockets only for now (mac/linux). windows named pipes not wired up
- newline+JSON framing is easy to debug, not the fastest framing ever

---

## Tests covered

- basic pub / sub / unsub
- multiple subscribers on one topic
- many publishes in a row
- subscribe/unsubscribe while publishing
- ipc: client A subscribe, client B publish
- ipc: unsubscribe
- ipc: server.bus.publish reaches remote subscriber

---

## Status

In-process bus + unix socket IPC working, with automated tests. Good enough base; shm / windows can come later if needed.
