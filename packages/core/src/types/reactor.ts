import type { EventEnvelope } from './event.js'
import type { Effect } from './effect.js'

export interface ReactorContext {
  readonly workflowId: string
  readonly tenantId: string
  readonly isReplay: boolean
}

export type ReactorFn<TState = unknown> = (
  event: EventEnvelope,
  state: TState,
  ctx: ReactorContext,
) => Effect[] | Promise<Effect[]>

export type ReactorMap<TState = unknown> = {
  readonly [eventType: string]: ReactorFn<TState>
}
