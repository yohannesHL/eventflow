import type { z } from 'zod'
import type { NewEvent } from './event.js'

export interface ActionContext<TState = unknown> {
  readonly state: TState
  readonly workflowId: string
  readonly tenantId: string
}

export interface ActionDefinition<
  TPayload = unknown,
  TState = unknown,
> {
  readonly name: string
  readonly schema: z.ZodType<TPayload>
  readonly validate?: (payload: TPayload, ctx: ActionContext<TState>) => void | never
  readonly toEvents: (payload: TPayload, ctx: ActionContext<TState>) => NewEvent[]
}
