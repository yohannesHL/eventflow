import type { WorkflowDefinition, EventEnvelope, Effect, ReactorContext } from '@eventflow/core'
import { executeReactors } from '@eventflow/runtime'

export async function getEffects<TState>(
  workflow: WorkflowDefinition<TState>,
  eventType: string,
  state: TState,
  payload: Record<string, unknown> = {},
): Promise<Effect[]> {
  const event: EventEnvelope = {
    id: 'test-event', workflowId: 'test-workflow', tenantId: 'test-tenant',
    type: eventType, version: 1, sequence: 1, globalSequence: 1,
    payload, metadata: {}, causationId: null, correlationId: null, createdAt: new Date(),
  }
  const ctx: ReactorContext = { workflowId: 'test-workflow', tenantId: 'test-tenant', isReplay: false }
  const { effects } = await executeReactors(workflow.reactors, event, state, ctx)
  return effects
}
