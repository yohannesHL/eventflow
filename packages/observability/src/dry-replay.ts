import type { WorkflowDefinition, EventEnvelope } from '@eventflow/core'
import type { PostgresStore } from '@eventflow/postgres'
import { replayWorkflow } from '@eventflow/runtime'

export interface DryReplayResult<TState> {
  finalState: TState
  eventCount: number
  stateHistory: Array<{ event: EventEnvelope; state: TState }>
  isDeterministic: boolean
  divergenceAt?: number
}

export async function dryReplay<TState>(store: PostgresStore, workflowDef: WorkflowDefinition<TState>, workflowId: string): Promise<DryReplayResult<TState>> {
  const events = await store.loadEvents(workflowId, 0)
  const typedEvents = events as unknown as EventEnvelope[]
  const run1 = replayWorkflow(workflowDef.reducer, workflowDef.initialState, typedEvents, 0, { trackHistory: true })
  const run2 = replayWorkflow(workflowDef.reducer, workflowDef.initialState, typedEvents, 0, { trackHistory: true })
  let isDeterministic = true
  let divergenceAt: number | undefined
  const history1 = run1.history ?? []
  const history2 = run2.history ?? []
  for (let i = 0; i < history1.length; i++) {
    if (JSON.stringify(history1[i]?.state) !== JSON.stringify(history2[i]?.state)) {
      isDeterministic = false; divergenceAt = i; break
    }
  }
  return { finalState: run1.state, eventCount: events.length, stateHistory: history1 as Array<{ event: EventEnvelope; state: TState }>, isDeterministic, divergenceAt }
}
