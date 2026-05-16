import type { EventEnvelope } from '@eventflow/core'

export interface DBEvent {
  id: string
  workflow_id: string
  tenant_id: string
  type: string
  version: number
  sequence: number
  global_sequence: number
  payload: Record<string, unknown>
  metadata: Record<string, unknown>
  causation_id: string | null
  correlation_id: string | null
  created_at: Date
}

export function mapDBEventToEnvelope(e: DBEvent): EventEnvelope {
  return {
    id: e.id,
    workflowId: e.workflow_id,
    tenantId: e.tenant_id,
    type: e.type,
    version: e.version,
    sequence: e.sequence,
    globalSequence: e.global_sequence,
    payload: e.payload,
    metadata: e.metadata,
    causationId: e.causation_id,
    correlationId: e.correlation_id,
    createdAt: e.created_at,
  }
}
