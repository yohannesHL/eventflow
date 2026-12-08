import type { EventEnvelope } from '@eventflow/core'
import type { PostgresStore } from '@eventflow/postgres'
import type { ProjectionDefinition } from './projection.js'
import { applyEvent } from './projection.js'
import { resetCheckpoint, saveCheckpoint } from './checkpoint.js'

export async function rebuildProjection<TState>(store: PostgresStore, projection: ProjectionDefinition<TState>, tenantId: string, batchSize = 1000): Promise<TState> {
  await resetCheckpoint(store, tenantId, projection.name)
  let state = projection.init()
  let lastGlobalSeq = 0
  let totalProcessed = 0
  while (true) {
    const events = await store.loadEventsByGlobalSequence(lastGlobalSeq, batchSize)
    if (events.length === 0) break
    for (const event of events) {
      state = applyEvent(projection, state, event as unknown as EventEnvelope)
      lastGlobalSeq = Number(event.global_sequence)
      totalProcessed++
    }
  }
  await saveCheckpoint(store, tenantId, projection.name, lastGlobalSeq, state as Record<string, unknown>, projection.version)
  return state
}
