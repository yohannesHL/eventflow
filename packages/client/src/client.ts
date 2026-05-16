import type { WorkflowDefinition, ActionDefinition, EventEnvelope } from '@eventflow/core'
import type { PostgresStore } from '@eventflow/postgres'
import { dispatchAction } from './dispatch.js'
import { getState, getEvents } from './query.js'
import { sendSignal, pauseWorkflow, resumeWorkflow, cancelWorkflow } from './signal.js'
import { replayWorkflowHistory, type ReplayHistoryEntry } from './replay-client.js'
import { subscribeToEvents, type EventHandler, type Subscription } from './subscribe.js'

export interface EventFlowClient<TState = unknown> {
  createWorkflow(params: {
    tenantId: string
    metadata?: Record<string, unknown>
    correlationId?: string
  }): Promise<{ workflowId: string }>
  dispatch<TPayload>(
    workflowId: string,
    tenantId: string,
    action: ActionDefinition<TPayload, TState>,
    payload: TPayload,
    opts?: { correlationId?: string; causationId?: string },
  ): Promise<EventEnvelope[]>
  getState(workflowId: string): Promise<{ state: TState; currentSeq: number }>
  getEvents(workflowId: string, afterSequence?: number): Promise<EventEnvelope[]>
  signal(workflowId: string, tenantId: string, signalName: string, payload?: unknown): Promise<void>
  pause(workflowId: string): Promise<void>
  resume(workflowId: string): Promise<void>
  cancel(workflowId: string, tenantId: string): Promise<void>
  replay(workflowId: string): Promise<ReplayHistoryEntry<TState>[]>
  subscribe(eventTypes: string[], handler: EventHandler): Subscription
}

export function createClient<TState>(
  store: PostgresStore,
  workflowDef: WorkflowDefinition<TState>,
): EventFlowClient<TState> {
  return {
    async createWorkflow(params) {
      const wf = await store.createWorkflow({
        tenantId: params.tenantId,
        name: workflowDef.name,
        version: workflowDef.version,
        metadata: params.metadata,
        correlationId: params.correlationId,
      })
      return { workflowId: wf.id }
    },
    async dispatch(workflowId, tenantId, action, payload, opts) {
      return dispatchAction(store, action, payload, {
        workflowId, tenantId,
        correlationId: opts?.correlationId,
        causationId: opts?.causationId,
      }, () => getState(store, workflowDef, workflowId))
    },
    async getState(workflowId) {
      return getState(store, workflowDef, workflowId)
    },
    async getEvents(workflowId, afterSequence) {
      return getEvents(store, workflowId, afterSequence)
    },
    async signal(workflowId, tenantId, signalName, payload) {
      return sendSignal(store, workflowId, tenantId, signalName, payload ?? {})
    },
    async pause(workflowId) { return pauseWorkflow(store, workflowId) },
    async resume(workflowId) { return resumeWorkflow(store, workflowId) },
    async cancel(workflowId, tenantId) { return cancelWorkflow(store, workflowId, tenantId) },
    async replay(workflowId) {
      return replayWorkflowHistory(store, workflowDef, workflowId)
    },
    subscribe(eventTypes, handler) {
      return subscribeToEvents(store, eventTypes, handler)
    },
  }
}
