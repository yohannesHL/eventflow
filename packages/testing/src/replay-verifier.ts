import type { WorkflowDefinition, EventEnvelope } from '@eventflow/core'
import { replayWorkflow, assertDeterministic } from '@eventflow/runtime'

export function verifyReplay<TState>(
  workflow: WorkflowDefinition<TState>,
  events: EventEnvelope[],
): { state: TState; isValid: boolean } {
  const { state } = replayWorkflow(workflow.reducer, workflow.initialState, events)
  try {
    assertDeterministic(workflow.reducer, workflow.initialState, events)
    return { state, isValid: true }
  } catch {
    return { state, isValid: false }
  }
}
