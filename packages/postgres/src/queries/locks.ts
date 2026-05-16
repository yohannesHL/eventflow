import type { Kysely } from 'kysely'
import { sql } from 'kysely'
import type { EventFlowDatabase } from '../database.js'

export async function acquireLock(
  db: Kysely<EventFlowDatabase>,
  workflowId: string,
  workerId: string,
  ttlMs: number,
): Promise<boolean> {
  const expiresAt = new Date(Date.now() + ttlMs)

  const result = await db
    .insertInto('workflow_locks')
    .values({
      workflow_id: workflowId,
      worker_id: workerId,
      expires_at: expiresAt,
    })
    .onConflict((oc) =>
      oc.column('workflow_id').doUpdateSet({
        worker_id: workerId,
        locked_at: sql`now()`,
        expires_at: sql`${expiresAt.toISOString()}::timestamptz`,
        heartbeat_at: sql`now()`,
      }).where(sql<boolean>`workflow_locks.expires_at < now()`),
    )
    .returningAll()
    .execute()

  return result.length > 0
}

export async function releaseLock(
  db: Kysely<EventFlowDatabase>,
  workflowId: string,
  workerId: string,
): Promise<void> {
  await db
    .deleteFrom('workflow_locks')
    .where('workflow_id', '=', workflowId)
    .where('worker_id', '=', workerId)
    .execute()
}

export async function heartbeat(
  db: Kysely<EventFlowDatabase>,
  workflowId: string,
  workerId: string,
  ttlMs: number,
): Promise<boolean> {
  const expiresAt = new Date(Date.now() + ttlMs)
  const result = await db
    .updateTable('workflow_locks')
    .set({ heartbeat_at: sql`now()`, expires_at: expiresAt })
    .where('workflow_id', '=', workflowId)
    .where('worker_id', '=', workerId)
    .executeTakeFirst()
  return BigInt(result.numUpdatedRows) > 0n
}
