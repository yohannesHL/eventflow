import type { EventEnvelope } from '@eventflow/core'
import type { PostgresStore } from '@eventflow/postgres'
import { mapDBEventToEnvelope, type DBEvent } from './utils.js'

export type EventHandler = (event: EventEnvelope) => void | Promise<void>

export interface Subscription {
  unsubscribe(): void
}

export function subscribeToEvents(
  store: PostgresStore,
  eventTypes: string[],
  handler: EventHandler,
  pollIntervalMs = 1000,
): Subscription {
  let lastGlobalSeq = 0
  let active = true

  const poll = async () => {
    while (active) {
      const dbEvents = await store.loadEventsByGlobalSequence(lastGlobalSeq, 100)
      for (const dbEvent of dbEvents) {
        if (eventTypes.length === 0 || eventTypes.includes(dbEvent.type)) {
          const event = mapDBEventToEnvelope(dbEvent as DBEvent)
          await handler(event)
        }
        lastGlobalSeq = Number(dbEvent.global_sequence)
      }
      await new Promise((r) => setTimeout(r, pollIntervalMs))
    }
  }

  poll().catch(console.error)

  return {
    unsubscribe() { active = false },
  }
}
