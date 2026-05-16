import type { WorkflowDefinition, EventEnvelope } from '@eventflow/core'
import type { PostgresStore } from '@eventflow/postgres'
import { replayWorkflow } from '@eventflow/runtime'

export interface DebugDump {
  workflowId: string
  workflowName: string
  status: string
  currentSeq: number
  eventCount: number
  events: Array<{ sequence: number; type: string; payload: unknown; createdAt: Date }>
  stateHistory: Array<{ afterEvent: string; sequence: number; state: unknown }>
  deadLetters: Array<{ handlerName: string; error: unknown; attempts: number }>
}

export async function debug<TState>(store: PostgresStore, workflowDef: WorkflowDefinition<TState>, workflowId: string): Promise<DebugDump> {
  const workflow = await store.getWorkflow(workflowId)
  if (!workflow) throw new Error(`Workflow not found: ${workflowId}`)
  const events = await store.loadEvents(workflowId, 0)
  const { history } = replayWorkflow(workflowDef.reducer, workflowDef.initialState, events as unknown as EventEnvelope[], 0, { trackHistory: true })
  const deadLetters = await store.db.selectFrom('dead_letter_events').selectAll().where('workflow_id', '=', workflowId).execute()
  return {
    workflowId,
    workflowName: workflow.name,
    status: workflow.status,
    currentSeq: Number(workflow.current_seq),
    eventCount: events.length,
    events: events.map((e) => ({ sequence: Number(e.sequence), type: e.type, payload: e.payload, createdAt: e.created_at })),
    stateHistory: (history ?? []).map((h) => ({ afterEvent: h.event.type, sequence: h.event.sequence, state: h.state })),
    deadLetters: deadLetters.map((dl) => ({ handlerName: dl.handler_name, error: dl.error, attempts: dl.attempts })),
  }
}
