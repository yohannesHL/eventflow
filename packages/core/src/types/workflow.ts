import type { z } from 'zod'
import type { EventEnvelope } from './event.js'
import type { ReactorMap } from './reactor.js'

export type WorkflowStatus = 'created' | 'running' | 'paused' | 'completed' | 'failed' | 'cancelled'

export type ReducerFn<TState = unknown, TEvent extends EventEnvelope = EventEnvelope> = (
  state: TState,
  event: TEvent,
) => TState

export interface WorkflowDefinition<TState = unknown> {
  readonly name: string
  readonly version: number
  readonly initialState: TState
  readonly schema?: {
    readonly state?: z.ZodType<TState>
    readonly events?: Record<string, z.ZodType>
  }
  readonly reducer: ReducerFn<TState>
  readonly reactors: ReactorMap<TState>
}

export interface WorkflowInstance {
  readonly id: string
  readonly tenantId: string
  readonly name: string
  readonly version: number
  readonly status: WorkflowStatus
  readonly currentSeq: number
  readonly metadata: Record<string, unknown>
  readonly correlationId: string | null
  readonly createdAt: Date
  readonly updatedAt: Date
}
