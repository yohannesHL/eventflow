import type { WorkflowDefinition, EventEnvelope } from '@eventflow/core'
import type { PostgresStore } from '@eventflow/postgres'
import { replayWorkflow } from '@eventflow/runtime'
import { mapDBEventToEnvelope, type DBEvent } from './utils.js'

export async function getState<TState>(
  store: PostgresStore,
  workflowDef: WorkflowDefinition<TState>,
  workflowId: string,
): Promise<{ state: TState; currentSeq: number }> {
  const snapshot = await store.loadSnapshot(workflowId)
  const snapshotSeq = snapshot ? Number(snapshot.sequence) : 0
  const snapshotState = snapshot ? (snapshot.state as TState) : workflowDef.initialState
  const dbEvents = await store.loadEvents(workflowId, snapshotSeq)

  const events: EventEnvelope[] = dbEvents.map((e) => mapDBEventToEnvelope(e as DBEvent))

  const { state, lastSequence } = replayWorkflow(
    workflowDef.reducer,
    snapshotState,
    events,
    snapshotSeq,
  )

  return { state, currentSeq: lastSequence }
}

export async function getEvents(
  store: PostgresStore,
  workflowId: string,
  afterSequence?: number,
): Promise<EventEnvelope[]> {
  const dbEvents = await store.loadEvents(workflowId, afterSequence)
  return dbEvents.map((e) => mapDBEventToEnvelope(e as DBEvent))
}
