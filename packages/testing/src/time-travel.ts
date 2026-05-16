import type { WorkflowDefinition, EventEnvelope } from '@eventflow/core'
import { replayWorkflow } from '@eventflow/runtime'

export interface TimeTravelResult<TState> {
  states: Array<{ sequence: number; event: EventEnvelope; state: TState }>
  stateAt(sequence: number): TState | undefined
}

export function timeTravel<TState>(
  workflow: WorkflowDefinition<TState>,
  events: EventEnvelope[],
): TimeTravelResult<TState> {
  const { history } = replayWorkflow(workflow.reducer, workflow.initialState, events, 0, { trackHistory: true })
  const states = (history ?? []).map((h) => ({ sequence: h.event.sequence, event: h.event, state: h.state }))
  return {
    states,
    stateAt(sequence: number) { return states.find((s) => s.sequence === sequence)?.state },
  }
}
