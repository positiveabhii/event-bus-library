export type EventHandler = (topic: string, payload: Buffer) => void

export type Subscription = {
  readonly id: number
  readonly topic: string
  unsubscribe(): void
}

type Sub = {
  id: number
  handler: EventHandler
}

export class EventBus {
  private topics = new Map<string, readonly Sub[]>()
  private nextId = 1

  subscribe(topic: string, handler: EventHandler): Subscription {
    if (!topic) throw new Error('topic is required')
    if (typeof handler !== 'function') throw new Error('handler is required')

    const id = this.nextId++
    const prev = this.topics.get(topic) ?? []
    // copy-on-write so publish can keep iterating an old snapshot safely
    this.topics.set(topic, [...prev, { id, handler }])

    return {
      id,
      topic,
      unsubscribe: () => this.unsubscribe(id),
    }
  }

  unsubscribe(id: number): boolean {
    for (const [topic, list] of this.topics) {
      const idx = list.findIndex((s) => s.id === id)
      if (idx === -1) continue

      const next = list.slice(0, idx).concat(list.slice(idx + 1))
      if (next.length === 0) this.topics.delete(topic)
      else this.topics.set(topic, next)
      return true
    }
    return false
  }

  publish(topic: string, payload: Buffer | Uint8Array | string): void {
    const list = this.topics.get(topic)
    if (!list || list.length === 0) return

    const data = Buffer.isBuffer(payload)
      ? payload
      : Buffer.from(payload as Uint8Array | string)

    // hand off async so publishers dont run subscriber code inline
    for (const sub of list) {
      queueMicrotask(() => {
        try {
          sub.handler(topic, data)
        } catch (err) {
          console.error(`event-bus handler error on "${topic}":`, err)
        }
      })
    }
  }

  subscriberCount(topic?: string): number {
    if (topic !== undefined) return this.topics.get(topic)?.length ?? 0
    let n = 0
    for (const list of this.topics.values()) n += list.length
    return n
  }
}
