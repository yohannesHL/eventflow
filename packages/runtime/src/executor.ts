import type { Effect, EventEnvelope, ReactorMap, ReactorContext } from '@eventflow/core'

export interface ExecuteReactorsResult {
  effects: Effect[]
  reactorName: string | null
  skipped: boolean
}

export async function executeReactors<TState>(
  reactors: ReactorMap<TState>,
  event: EventEnvelope,
  state: TState,
  ctx: ReactorContext,
): Promise<ExecuteReactorsResult> {
  const reactor = reactors[event.type]

  if (!reactor) {
    return { effects: [], reactorName: null, skipped: false }
  }

  if (ctx.isReplay) {
    return { effects: [], reactorName: event.type, skipped: true }
  }

  const effects = await reactor(event, state, ctx)

  return {
    effects,
    reactorName: event.type,
    skipped: false,
  }
}
