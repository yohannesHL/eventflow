import type { EventEnvelope, NewEvent } from '@eventflow/core'

export interface InMemoryEventStore {
  append(workflowId: string, events: NewEvent[]): EventEnvelope[]
  load(workflowId: string, afterSequence?: number): EventEnvelope[]
  all(): EventEnvelope[]
  clear(): void
  readonly events: EventEnvelope[]
}

export function createInMemoryStore(): InMemoryEventStore {
  let allEvents: EventEnvelope[] = []
  let globalSeq = 0
  const seqByWorkflow = new Map<string, number>()

  return {
    append(workflowId, newEvents) {
      const currentSeq = seqByWorkflow.get(workflowId) ?? 0
      const envelopes: EventEnvelope[] = newEvents.map((e, i) => ({
        id: `evt-${globalSeq + i + 1}`,
        workflowId,
        tenantId: 'test-tenant',
        type: e.type,
        version: 1,
        sequence: currentSeq + i + 1,
        globalSequence: globalSeq + i + 1,
        payload: (e.payload ?? {}) as Record<string, unknown>,
        metadata: (e.metadata ?? {}) as Record<string, unknown>,
        causationId: e.causationId ?? null,
        correlationId: e.correlationId ?? null,
        createdAt: new Date(),
      }))
      allEvents = [...allEvents, ...envelopes]
      globalSeq += newEvents.length
      seqByWorkflow.set(workflowId, currentSeq + newEvents.length)
      return envelopes
    },
    load(workflowId, afterSequence = 0) {
      return allEvents.filter((e) => e.workflowId === workflowId && e.sequence > afterSequence)
    },
    all() { return [...allEvents] },
    clear() { allEvents = []; globalSeq = 0; seqByWorkflow.clear() },
    get events() { return [...allEvents] },
  }
}
