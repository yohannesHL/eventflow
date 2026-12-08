import type { EventEnvelope, ReducerFn } from '@eventflow/core'

export interface ReplayResult<TState> {
  state: TState
  lastSequence: number
  eventCount: number
  history?: Array<{ event: EventEnvelope; state: TState }>
}

export interface ReplayOptions {
  trackHistory?: boolean
}

export function replayWorkflow<TState>(
  reducer: ReducerFn<TState>,
  initialState: TState,
  events: EventEnvelope[],
  startSequence = 0,
  options: ReplayOptions = {},
): ReplayResult<TState> {
  let state = initialState
  let lastSequence = startSequence
  const history: Array<{ event: EventEnvelope; state: TState }> = []

  for (const event of events) {
    state = reducer(state, event)
    lastSequence = event.sequence

    if (options.trackHistory) {
      history.push({ event, state })
    }
  }

  const result: ReplayResult<TState> = {
    state,
    lastSequence,
    eventCount: events.length,
  }

  if (options.trackHistory) {
    result.history = history
  }

  return result
}
