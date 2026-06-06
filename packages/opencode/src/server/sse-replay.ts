const DEFAULT_RING_SIZE = 1024

export type StoredSseEvent<T> = {
  id: number
  data: T
}

export class SSEReplayBuffer<T> {
  private ring: StoredSseEvent<T>[] = []
  private listeners = new Set<(event: StoredSseEvent<T>) => void>()
  private nextID = 0

  constructor(private maxSize = DEFAULT_RING_SIZE) {}

  publish(data: T) {
    const event = { id: ++this.nextID, data }
    this.ring.push(event)
    if (this.ring.length > this.maxSize) this.ring.shift()
    this.listeners.forEach((listener) => listener(event))
    return event
  }

  subscribe(listener: (event: StoredSseEvent<T>) => void) {
    this.listeners.add(listener)
    return () => {
      this.listeners.delete(listener)
    }
  }

  eventsAfter(lastEventID: number) {
    if (lastEventID <= 0) return []
    return this.ring.filter((event) => event.id > lastEventID)
  }
}

export function parseLastEventId(value: string | undefined) {
  if (!value) return 0
  const parsed = Number.parseInt(value, 10)
  return Number.isSafeInteger(parsed) && parsed > 0 ? parsed : 0
}
