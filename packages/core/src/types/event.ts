export interface EventMetadata {
  readonly [key: string]: unknown
}

export interface WorkflowEvent<TPayload = Record<string, unknown>> {
  readonly type: string
  readonly payload: TPayload
}

export interface EventEnvelope<TPayload = Record<string, unknown>> {
  readonly id: string
  readonly workflowId: string
  readonly tenantId: string
  readonly type: string
  readonly version: number
  readonly sequence: number
  readonly globalSequence: number
  readonly payload: TPayload
  readonly metadata: EventMetadata
  readonly causationId: string | null
  readonly correlationId: string | null
  readonly createdAt: Date
}

export interface NewEvent<TPayload = Record<string, unknown>> {
  readonly type: string
  readonly payload: TPayload
  readonly metadata?: EventMetadata
  readonly causationId?: string
  readonly correlationId?: string
}
