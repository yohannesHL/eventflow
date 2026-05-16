import type { WorkflowDefinition, EventEnvelope, Effect, ReactorContext } from '@eventflow/core'
import type { PostgresStore } from '@eventflow/postgres'
import { replayWorkflow, executeReactors, interpretEffects, shouldSnapshot, makeIdempotencyKey } from '@eventflow/runtime'
import type { EffectHandlers } from '@eventflow/runtime'
import { parseDuration } from './utils.js'

export interface ProcessResult {
  workflowId: string
  eventsProcessed: number
  effectsExecuted: number
  status: 'completed' | 'paused' | 'error'
  error?: unknown
}

export async function processWorkflow(
  store: PostgresStore,
  workflow: WorkflowDefinition,
  workflowId: string,
  tenantId: string,
  workerId: string,
  config: { maxRetryAttempts: number; snapshotEvery: number },
): Promise<ProcessResult> {
  let eventsProcessed = 0
  let effectsExecuted = 0

  const snapshot = await store.loadSnapshot(workflowId)
  const snapshotSeq = snapshot ? Number(snapshot.sequence) : 0
  const snapshotState = snapshot ? snapshot.state : workflow.initialState
  const dbEvents = await store.loadEvents(workflowId, snapshotSeq)

  const events: EventEnvelope[] = dbEvents.map((e) => ({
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
  }))

  const { state, lastSequence } = replayWorkflow(
    workflow.reducer,
    snapshotState as typeof workflow.initialState,
    events,
    snapshotSeq,
  )

  const allEvents = events

  for (const event of allEvents) {
    const reactor = workflow.reactors[event.type]
    if (!reactor) continue

    const idempotencyKey = makeIdempotencyKey(workflowId, event.id, event.type)
    const alreadyExecuted = await store.hasExecuted(idempotencyKey)
    if (alreadyExecuted) continue

    const ctx: ReactorContext = { workflowId, tenantId, isReplay: false }

    try {
      const { effects } = await executeReactors(workflow.reactors, event, state, ctx)

      let paused = false
      const effectHandlers: EffectHandlers = {
        async onEmit(eventType, payload) {
          await store.appendEvents({
            workflowId,
            tenantId,
            events: [{ type: eventType, payload: payload as Record<string, unknown>, causationId: event.id }],
            expectedSeq: lastSequence + eventsProcessed,
          })
          effectsExecuted++
        },
        async onSchedule(eventType, delay, payload) {
          const delayMs = parseDuration(delay)
          await store.scheduleEvent({
            workflowId,
            tenantId,
            eventType,
            payload: (payload as Record<string, unknown>) ?? {},
            scheduledFor: new Date(Date.now() + delayMs),
          })
          effectsExecuted++
        },
        async onAction(name, payload) {
          effectsExecuted++
        },
        async onPause(reason) {
          await store.updateWorkflowStatus(workflowId, 'paused')
          paused = true
          effectsExecuted++
        },
        async onLog(level, message) {
          console.log(`[${level}] [${workflowId}] ${message}`)
        },
      }

      await interpretEffects(effects, effectHandlers)

      await store.recordExecution({
        workflowId,
        tenantId,
        eventId: event.id,
        handlerName: event.type,
        idempotencyKey,
        status: 'completed',
      })

      eventsProcessed++

      if (paused) {
        return { workflowId, eventsProcessed, effectsExecuted, status: 'paused' }
      }
    } catch (error) {
      await store.recordExecution({
        workflowId,
        tenantId,
        eventId: event.id,
        handlerName: event.type,
        idempotencyKey,
        status: 'failed',
        error: { message: String(error), stack: (error as Error)?.stack },
      })

      await store.insertDeadLetter({
        workflowId,
        tenantId,
        eventId: event.id,
        handlerName: event.type,
        error: { message: String(error), stack: (error as Error)?.stack },
        attempts: config.maxRetryAttempts,
        maxAttempts: config.maxRetryAttempts,
        payload: event.payload as Record<string, unknown>,
      })

      return { workflowId, eventsProcessed, effectsExecuted, status: 'error', error }
    }
  }

  const eventCount = await store.getEventCount(workflowId)
  if (shouldSnapshot(eventCount, snapshotSeq, { snapshotEvery: config.snapshotEvery })) {
    await store.saveSnapshot({
      workflowId,
      tenantId,
      sequence: lastSequence,
      state: state as Record<string, unknown>,
      version: workflow.version,
    })
  }

  return { workflowId, eventsProcessed, effectsExecuted, status: 'completed' }
}
