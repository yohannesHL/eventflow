import { DeterminismError } from '@eventflow/core'
import type { EventEnvelope, ReducerFn } from '@eventflow/core'
import { replayWorkflow } from './replay.js'

export function assertDeterministic<TState>(
  reducer: ReducerFn<TState>,
  initialState: TState,
  events: EventEnvelope[],
): void {
  const run1 = replayWorkflow(reducer, initialState, events)
  const run2 = replayWorkflow(reducer, initialState, events)

  const json1 = JSON.stringify(run1.state)
  const json2 = JSON.stringify(run2.state)

  if (json1 !== json2) {
    throw new DeterminismError(
      `Non-deterministic reducer detected. Run 1: ${json1}, Run 2: ${json2}`,
    )
  }
}
