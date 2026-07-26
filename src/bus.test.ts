import { describe, it, expect } from 'vitest'
import { EventBus } from './bus.js'

function tick() {
  return new Promise<void>((resolve) => queueMicrotask(resolve))
}

describe('EventBus', () => {
  it('delivers a published event to a subscriber', async () => {
    const bus = new EventBus()
    let got: Buffer | null = null

    bus.subscribe('orders', (_topic, payload) => {
      got = payload
    })

    bus.publish('orders', Buffer.from('hello'))
    await tick()

    expect(got?.toString()).toBe('hello')
  })

  it('supports string payloads', async () => {
    const bus = new EventBus()
    let got = ''

    bus.subscribe('chat', (_t, payload) => {
      got = payload.toString()
    })

    bus.publish('chat', 'hey')
    await tick()

    expect(got).toBe('hey')
  })

  it('does not deliver to other topics', async () => {
    const bus = new EventBus()
    let hits = 0

    bus.subscribe('a', () => {
      hits++
    })

    bus.publish('b', 'nope')
    await tick()

    expect(hits).toBe(0)
  })

  it('fans out to multiple subscribers', async () => {
    const bus = new EventBus()
    const seen: string[] = []

    bus.subscribe('t', () => seen.push('one'))
    bus.subscribe('t', () => seen.push('two'))

    bus.publish('t', 'x')
    await tick()

    expect(seen.sort()).toEqual(['one', 'two'])
  })

  it('unsubscribe stops future deliveries', async () => {
    const bus = new EventBus()
    let hits = 0

    const sub = bus.subscribe('t', () => {
      hits++
    })

    bus.publish('t', '1')
    await tick()
    expect(hits).toBe(1)

    sub.unsubscribe()
    bus.publish('t', '2')
    await tick()
    expect(hits).toBe(1)
    expect(bus.subscriberCount('t')).toBe(0)
  })

  it('subscribe after publish does not get past events', async () => {
    const bus = new EventBus()
    let hits = 0

    bus.publish('t', 'missed')
    bus.subscribe('t', () => {
      hits++
    })
    await tick()

    expect(hits).toBe(0)
  })

  it('handler throw does not break the bus', async () => {
    const bus = new EventBus()
    let ok = false

    bus.subscribe('t', () => {
      throw new Error('boom')
    })
    bus.subscribe('t', () => {
      ok = true
    })

    bus.publish('t', 'x')
    await tick()

    expect(ok).toBe(true)
  })

  it('handles many publishes without blowing up', async () => {
    const bus = new EventBus()
    let count = 0

    bus.subscribe('hot', () => {
      count++
    })

    const n = 1000
    for (let i = 0; i < n; i++) {
      bus.publish('hot', String(i))
    }

    // flush all the microtasks we queued
    for (let i = 0; i < n; i++) await tick()

    expect(count).toBe(n)
  })

  it('can subscribe / unsubscribe while publishing', async () => {
    const bus = new EventBus()
    let hits = 0

    const sub = bus.subscribe('t', () => {
      hits++
    })

    bus.publish('t', 'a')
    sub.unsubscribe()
    bus.subscribe('t', () => {
      hits += 10
    })
    bus.publish('t', 'b')

    await tick()
    await tick()

    // first publish may still fire once (in-flight), second goes to new sub
    expect(hits).toBeGreaterThan(0)
    expect(bus.subscriberCount('t')).toBe(1)
  })

  it('rejects empty topic', () => {
    const bus = new EventBus()
    expect(() => bus.subscribe('', () => {})).toThrow()
  })
})
