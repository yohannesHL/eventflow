import type { ActionDefinition, NewEvent, EventEnvelope } from '@eventflow/core'
import { ValidationError } from '@eventflow/core'
import type { PostgresStore } from '@eventflow/postgres'

export interface DispatchOptions {
  workflowId: string
  tenantId: string
  correlationId?: string
  causationId?: string
}

export async function dispatchAction<TPayload, TState>(
  store: PostgresStore,
  action: ActionDefinition<TPayload, TState>,
  payload: unknown,
  options: DispatchOptions,
  getState: () => Promise<{ state: TState; currentSeq: number }>,
): Promise<EventEnvelope[]> {
  const parsed = action.schema.parse(payload) as TPayload
  const { state, currentSeq } = await getState()

  if (action.validate) {
    try {
      action.validate(parsed, {
        state,
        workflowId: options.workflowId,
        tenantId: options.tenantId,
      })
    } catch (err) {
      throw new ValidationError(`Action '${action.name}' validation failed: ${err}`)
    }
  }

  const newEvents = action.toEvents(parsed, {
    state,
    workflowId: options.workflowId,
    tenantId: options.tenantId,
  })

  const eventsWithMeta: NewEvent[] = newEvents.map((e) => ({
    ...e,
    correlationId: options.correlationId,
    causationId: options.causationId,
  }))

  const result = await store.appendEvents({
    workflowId: options.workflowId,
    tenantId: options.tenantId,
    events: eventsWithMeta,
    expectedSeq: currentSeq,
  })

  return result.events as unknown as EventEnvelope[]
}
