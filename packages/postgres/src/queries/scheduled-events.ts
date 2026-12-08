import type { Kysely, Selectable } from 'kysely'
import { sql } from 'kysely'
import type { EventFlowDatabase, ScheduledEventsTable } from '../database.js'

export async function scheduleEvent(
  db: Kysely<EventFlowDatabase>,
  params: {
    workflowId: string
    tenantId: string
    eventType: string
    payload?: Record<string, unknown>
    scheduledFor: Date
    cronExpr?: string
  },
): Promise<Selectable<ScheduledEventsTable>> {
  return await db
    .insertInto('scheduled_events')
    .values({
      workflow_id: params.workflowId,
      tenant_id: params.tenantId,
      event_type: params.eventType,
      payload: params.payload ?? {},
      scheduled_for: params.scheduledFor,
      status: 'pending',
      cron_expr: params.cronExpr ?? null,
    })
    .returningAll()
    .executeTakeFirstOrThrow()
}

export async function getPendingScheduled(
  db: Kysely<EventFlowDatabase>,
  limit = 100,
): Promise<Selectable<ScheduledEventsTable>[]> {
  return await db
    .selectFrom('scheduled_events')
    .selectAll()
    .where('status', '=', 'pending')
    .where(sql<boolean>`scheduled_for <= now()`)
    .orderBy('scheduled_for', 'asc')
    .limit(limit)
    .execute()
}

export async function markFired(
  db: Kysely<EventFlowDatabase>,
  id: string,
): Promise<void> {
  await db
    .updateTable('scheduled_events')
    .set({ status: 'fired', fired_at: sql`now()` })
    .where('id', '=', id)
    .execute()
}

export async function cancelScheduled(
  db: Kysely<EventFlowDatabase>,
  workflowId: string,
  eventType?: string,
): Promise<void> {
  let query = db
    .updateTable('scheduled_events')
    .set({ status: 'cancelled' })
    .where('workflow_id', '=', workflowId)
    .where('status', '=', 'pending')

  if (eventType) {
    query = query.where('event_type', '=', eventType)
  }

  await query.execute()
}
