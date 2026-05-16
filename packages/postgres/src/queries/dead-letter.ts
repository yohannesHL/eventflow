import type { Kysely } from 'kysely'
import type { EventFlowDatabase, DeadLetterEventsTable } from '../database.js'
import type { Selectable } from 'kysely'

export async function insertDeadLetter(
  db: Kysely<EventFlowDatabase>,
  params: {
    workflowId: string
    tenantId: string
    eventId?: string
    handlerName: string
    error: Record<string, unknown>
    attempts: number
    maxAttempts: number
    payload: Record<string, unknown>
  },
): Promise<Selectable<DeadLetterEventsTable>> {
  return await db
    .insertInto('dead_letter_events')
    .values({
      workflow_id: params.workflowId,
      tenant_id: params.tenantId,
      event_id: params.eventId ?? null,
      handler_name: params.handlerName,
      error: params.error,
      attempts: params.attempts,
      max_attempts: params.maxAttempts,
      payload: params.payload,
    })
    .returningAll()
    .executeTakeFirstOrThrow()
}

export async function getDeadLetters(
  db: Kysely<EventFlowDatabase>,
  tenantId: string,
  limit = 100,
): Promise<Selectable<DeadLetterEventsTable>[]> {
  return await db
    .selectFrom('dead_letter_events')
    .selectAll()
    .where('tenant_id', '=', tenantId)
    .orderBy('created_at', 'desc')
    .limit(limit)
    .execute()
}

export async function deleteDeadLetter(
  db: Kysely<EventFlowDatabase>,
  id: string,
): Promise<void> {
  await db
    .deleteFrom('dead_letter_events')
    .where('id', '=', id)
    .execute()
}
