import type { z } from 'zod'
import type { ActionDefinition, ActionContext } from './types/index.js'
import type { NewEvent } from './types/event.js'

export interface DefineActionOptions<TPayload, TState = unknown> {
  readonly name: string
  readonly schema: z.ZodType<TPayload>
  readonly validate?: (payload: TPayload, ctx: ActionContext<TState>) => void | never
  readonly toEvents: (payload: TPayload, ctx: ActionContext<TState>) => NewEvent[]
}

export function defineAction<TPayload, TState = unknown>(
  options: DefineActionOptions<TPayload, TState>,
): ActionDefinition<TPayload, TState> {
  if (!options.name || typeof options.name !== 'string') {
    throw new Error('Action name must be a non-empty string')
  }

  const definition: ActionDefinition<TPayload, TState> = {
    name: options.name,
    schema: options.schema,
    validate: options.validate,
    toEvents: options.toEvents,
  }

  return Object.freeze(definition)
}
