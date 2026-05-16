import type { Kysely } from 'kysely'
import type { EventFlowDatabase } from '../database.js'

export function makeIdempotencyKey(
  workflowId: string,
  eventId: string,
  handlerName: string,
): string {
  return `${workflowId}:${eventId}:${handlerName}`
}

export async function hasExecuted(
  db: Kysely<EventFlowDatabase>,
  idempotencyKey: string,
): Promise<boolean> {
  const result = await db
    .selectFrom('handler_executions')
    .select('id')
    .where('idempotency_key', '=', idempotencyKey)
    .executeTakeFirst()
  return result !== undefined
}

export async function recordExecution(
  db: Kysely<EventFlowDatabase>,
  params: {
    workflowId: string
    tenantId: string
    eventId: string
    handlerName: string
    idempotencyKey: string
    status: string
    result?: Record<string, unknown>
    error?: Record<string, unknown>
    attempts?: number
  },
): Promise<void> {
  await db
    .insertInto('handler_executions')
    .values({
      workflow_id: params.workflowId,
      tenant_id: params.tenantId,
      event_id: params.eventId,
      handler_name: params.handlerName,
      idempotency_key: params.idempotencyKey,
      status: params.status,
      result: params.result ?? null,
      error: params.error ?? null,
      attempts: params.attempts ?? 1,
    })
    .onConflict((oc) => oc.column('idempotency_key').doNothing())
    .execute()
}

export async function getUnprocessedEventIds(
  db: Kysely<EventFlowDatabase>,
  workflowId: string,
  reactorNames: string[],
): Promise<string[]> {
  if (reactorNames.length === 0) return []

  const processed = await db
    .selectFrom('handler_executions')
    .select('event_id')
    .where('workflow_id', '=', workflowId)
    .where('handler_name', 'in', reactorNames)
    .where('status', '=', 'completed')
    .execute()

  const processedIds = new Set(processed.map((r) => r.event_id))

  const allEvents = await db
    .selectFrom('workflow_events')
    .select('id')
    .where('workflow_id', '=', workflowId)
    .orderBy('sequence', 'asc')
    .execute()

  return allEvents.filter((e) => !processedIds.has(e.id)).map((e) => e.id)
}
