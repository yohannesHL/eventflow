import type { WorkflowDefinition, EventEnvelope } from '@eventflow/core'
import type { PostgresStore } from '@eventflow/postgres'
import { replayWorkflow } from '@eventflow/runtime'
import { mapDBEventToEnvelope, type DBEvent } from './utils.js'

export interface ReplayHistoryEntry<TState> {
  event: EventEnvelope
  state: TState
}

export async function replayWorkflowHistory<TState>(
  store: PostgresStore,
  workflowDef: WorkflowDefinition<TState>,
  workflowId: string,
): Promise<ReplayHistoryEntry<TState>[]> {
  const dbEvents = await store.loadEvents(workflowId, 0)
  const events: EventEnvelope[] = dbEvents.map((e) => mapDBEventToEnvelope(e as DBEvent))

  const { history } = replayWorkflow(
    workflowDef.reducer,
    workflowDef.initialState,
    events,
    0,
    { trackHistory: true },
  )
  return (history ?? []) as ReplayHistoryEntry<TState>[]
}
