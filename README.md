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

| term | meaning |
|------|---------|
| **bus** | the shared thing processes talk through |
| **topic** | named channel, like `"user.created"` |
| **event** | topic + payload (+ maybe a small header) |
| **publisher** | process / thread that calls `publish` |
| **subscriber** | process / thread that registered a callback / queue for a topic |
| **subscription** | the handle you get back from subscribe; used to unsubscribe |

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

## Implementation notes (planned)

Language: TBD while building (leaning Go or Rust — both fine for concurrent IPC).

Rough modules:

- `bus` — public API (Publish / Subscribe / Unsubscribe)
- `router` — topic → subscribers map, concurrent snapshot updates
- `transport` — inproc + IPC (unix socket / shm)
- `tests` — concurrency + basic behaviour

Keep deps minimal. No external broker.

---

## Setup / usage

*(fill in after code lands)*

```
# build
...

# run tests
...
```

Example (sketch):

```
bus := Open("my-bus")
sub := bus.Subscribe("orders", func(ev Event) { ... })
bus.Publish("orders", []byte(`{"id":1}`))
sub.Unsubscribe()
```

---

## Known limitations / tradeoffs

- at-most-once + possible drops under load = simple, but not for money-moving workflows
- IPC adds latency vs pure in-process; shared memory would be faster but harder to get right
- no replay / history — subscribers only see events after they join
- subscription changes are correct but not free; we assumed they’re rare so that’s ok
- targeting high publish RPS means we favour read-heavy structures over a single giant mutex

---

## Tests

Automated tests should cover atleast:

- basic pub / sub / unsub
- multiple subscribers on one topic
- concurrent publishers
- subscribe/unsubscribe while publishing (no crash, no obvious corruption)
- process A publish → process B receive (IPC smoke test)

How to run: TBD once project skeleton exists.

---

## Status

Design / assumptions written down first. Implementation next.
