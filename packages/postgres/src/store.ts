import type { Kysely } from 'kysely'
import type { EventFlowDatabase } from './database.js'
import type { NewEvent, EventEnvelope } from '@eventflow/core'
import * as workflowQueries from './queries/workflows.js'
import * as eventQueries from './queries/events.js'
import * as snapshotQueries from './queries/snapshots.js'
import * as lockQueries from './queries/locks.js'
import * as handlerQueries from './queries/handler-executions.js'
import * as deadLetterQueries from './queries/dead-letter.js'
import * as scheduledQueries from './queries/scheduled-events.js'

export interface PostgresStore {
  // Workflows
  createWorkflow(params: workflowQueries.CreateWorkflowParams): ReturnType<typeof workflowQueries.createWorkflow>
  getWorkflow(workflowId: string): ReturnType<typeof workflowQueries.getWorkflow>
  updateWorkflowStatus(workflowId: string, status: string): ReturnType<typeof workflowQueries.updateWorkflowStatus>
  getWorkflowsByStatus(tenantId: string, status: string, limit?: number): ReturnType<typeof workflowQueries.getWorkflowsByStatus>

  // Events
  appendEvents(params: eventQueries.AppendEventsParams): ReturnType<typeof eventQueries.appendEvents>
  loadEvents(workflowId: string, afterSequence?: number, limit?: number): ReturnType<typeof eventQueries.loadEvents>
  loadEventsByGlobalSequence(afterGlobalSequence: number, limit?: number): ReturnType<typeof eventQueries.loadEventsByGlobalSequence>
  getEventCount(workflowId: string): ReturnType<typeof eventQueries.getEventCount>

  // Snapshots
  loadSnapshot(workflowId: string): ReturnType<typeof snapshotQueries.loadSnapshot>
  saveSnapshot(params: {
    workflowId: string
    tenantId: string
    sequence: number
    state: Record<string, unknown>
    version: number
  }): ReturnType<typeof snapshotQueries.saveSnapshot>

  // Locks
  acquireLock(workflowId: string, workerId: string, ttlMs: number): ReturnType<typeof lockQueries.acquireLock>
  releaseLock(workflowId: string, workerId: string): ReturnType<typeof lockQueries.releaseLock>
  heartbeat(workflowId: string, workerId: string, ttlMs: number): ReturnType<typeof lockQueries.heartbeat>

  // Handler Executions
  hasExecuted(idempotencyKey: string): ReturnType<typeof handlerQueries.hasExecuted>
  recordExecution(params: {
    workflowId: string
    tenantId: string
    eventId: string
    handlerName: string
    idempotencyKey: string
    status: string
    result?: Record<string, unknown>
    error?: Record<string, unknown>
    attempts?: number
  }): ReturnType<typeof handlerQueries.recordExecution>
  makeIdempotencyKey: typeof handlerQueries.makeIdempotencyKey

  // Dead Letter
  insertDeadLetter(params: {
    workflowId: string
    tenantId: string
    eventId?: string
    handlerName: string
    error: Record<string, unknown>
    attempts: number
    maxAttempts: number
    payload: Record<string, unknown>
  }): ReturnType<typeof deadLetterQueries.insertDeadLetter>
  getDeadLetters(tenantId: string, limit?: number): ReturnType<typeof deadLetterQueries.getDeadLetters>
  deleteDeadLetter(id: string): ReturnType<typeof deadLetterQueries.deleteDeadLetter>

  // Scheduled Events
  scheduleEvent(params: {
    workflowId: string
    tenantId: string
    eventType: string
    payload?: Record<string, unknown>
    scheduledFor: Date
    cronExpr?: string
  }): ReturnType<typeof scheduledQueries.scheduleEvent>
  getPendingScheduled(limit?: number): ReturnType<typeof scheduledQueries.getPendingScheduled>
  markFired(id: string): ReturnType<typeof scheduledQueries.markFired>
  cancelScheduled(workflowId: string, eventType?: string): ReturnType<typeof scheduledQueries.cancelScheduled>

  // Raw DB access
  db: Kysely<EventFlowDatabase>
}

export function createPostgresStore(db: Kysely<EventFlowDatabase>): PostgresStore {
  return {
    createWorkflow: (params) => workflowQueries.createWorkflow(db, params),
    getWorkflow: (id) => workflowQueries.getWorkflow(db, id),
    updateWorkflowStatus: (id, status) => workflowQueries.updateWorkflowStatus(db, id, status),
    getWorkflowsByStatus: (tenantId, status, limit?) => workflowQueries.getWorkflowsByStatus(db, tenantId, status, limit),

    appendEvents: (params) => eventQueries.appendEvents(db, params),
    loadEvents: (workflowId, afterSeq?, limit?) => eventQueries.loadEvents(db, workflowId, afterSeq, limit),
    loadEventsByGlobalSequence: (afterGlobalSeq, limit?) => eventQueries.loadEventsByGlobalSequence(db, afterGlobalSeq, limit),
    getEventCount: (workflowId) => eventQueries.getEventCount(db, workflowId),

    loadSnapshot: (workflowId) => snapshotQueries.loadSnapshot(db, workflowId),
    saveSnapshot: (params) => snapshotQueries.saveSnapshot(db, params),

    acquireLock: (workflowId, workerId, ttl) => lockQueries.acquireLock(db, workflowId, workerId, ttl),
    releaseLock: (workflowId, workerId) => lockQueries.releaseLock(db, workflowId, workerId),
    heartbeat: (workflowId, workerId, ttl) => lockQueries.heartbeat(db, workflowId, workerId, ttl),

    hasExecuted: (key) => handlerQueries.hasExecuted(db, key),
    recordExecution: (params) => handlerQueries.recordExecution(db, params),
    makeIdempotencyKey: handlerQueries.makeIdempotencyKey,

    insertDeadLetter: (params) => deadLetterQueries.insertDeadLetter(db, params),
    getDeadLetters: (tenantId, limit?) => deadLetterQueries.getDeadLetters(db, tenantId, limit),
    deleteDeadLetter: (id) => deadLetterQueries.deleteDeadLetter(db, id),

    scheduleEvent: (params) => scheduledQueries.scheduleEvent(db, params),
    getPendingScheduled: (limit?) => scheduledQueries.getPendingScheduled(db, limit),
    markFired: (id) => scheduledQueries.markFired(db, id),
    cancelScheduled: (workflowId, eventType?) => scheduledQueries.cancelScheduled(db, workflowId, eventType),

    db,
  }
}
