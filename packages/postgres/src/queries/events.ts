import type { Kysely, Selectable } from 'kysely'
import { sql } from 'kysely'
import type { EventFlowDatabase, WorkflowEventsTable } from '../database.js'
import type { NewEvent } from '@eventflow/core'

export interface AppendEventsParams {
  workflowId: string
  tenantId: string
  events: NewEvent[]
  expectedSeq: number
}

export interface AppendEventsResult {
  events: Selectable<WorkflowEventsTable>[]
  newSeq: number
}

export async function appendEvents(
  db: Kysely<EventFlowDatabase>,
  params: AppendEventsParams,
): Promise<AppendEventsResult> {
  const { workflowId, tenantId, events, expectedSeq } = params

  if (events.length === 0) {
    return { events: [], newSeq: expectedSeq }
  }

  return await db.transaction().execute(async (trx) => {
    await sql`SELECT pg_advisory_xact_lock(hashtext(${workflowId}))`.execute(trx)

    const workflow = await trx
      .selectFrom('workflows')
      .select('current_seq')
      .where('id', '=', workflowId)
      .executeTakeFirstOrThrow()

    if (Number(workflow.current_seq) !== expectedSeq) {
      throw new Error(
        `Concurrency conflict: expected seq ${expectedSeq} but got ${workflow.current_seq}`,
      )
    }

    const rows = events.map((event, i) => ({
      workflow_id: workflowId,
      tenant_id: tenantId,
      type: event.type,
      version: 1,
      sequence: expectedSeq + i + 1,
      payload: event.payload ?? {},
      metadata: event.metadata ?? {},
      causation_id: event.causationId ?? null,
      correlation_id: event.correlationId ?? null,
    }))

    const inserted = await trx
      .insertInto('workflow_events')
      .values(rows)
      .returningAll()
      .execute()

    const newSeq = expectedSeq + events.length
    await trx
      .updateTable('workflows')
      .set({ current_seq: newSeq, updated_at: sql`now()` })
      .where('id', '=', workflowId)
      .execute()

    return { events: inserted, newSeq }
  })
}

export async function loadEvents(
  db: Kysely<EventFlowDatabase>,
  workflowId: string,
  afterSequence = 0,
  limit?: number,
): Promise<Selectable<WorkflowEventsTable>[]> {
  let query = db
    .selectFrom('workflow_events')
    .selectAll()
    .where('workflow_id', '=', workflowId)
    .where('sequence', '>', afterSequence)
    .orderBy('sequence', 'asc')

  if (limit !== undefined) {
    query = query.limit(limit)
  }

  return await query.execute()
}

export async function loadEventsByGlobalSequence(
  db: Kysely<EventFlowDatabase>,
  afterGlobalSequence: number,
  limit = 1000,
): Promise<Selectable<WorkflowEventsTable>[]> {
  return await db
    .selectFrom('workflow_events')
    .selectAll()
    .where('global_sequence', '>', afterGlobalSequence)
    .orderBy('global_sequence', 'asc')
    .limit(limit)
    .execute()
}

export async function getEventCount(
  db: Kysely<EventFlowDatabase>,
  workflowId: string,
): Promise<number> {
  const result = await db
    .selectFrom('workflow_events')
    .select(sql<number>`count(*)`.as('count'))
    .where('workflow_id', '=', workflowId)
    .executeTakeFirstOrThrow()
  return Number(result.count)
}
