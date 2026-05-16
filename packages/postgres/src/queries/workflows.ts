import type { Kysely, Selectable } from 'kysely'
import { sql } from 'kysely'
import type { EventFlowDatabase, WorkflowsTable } from '../database.js'

export interface CreateWorkflowParams {
  tenantId: string
  name: string
  version: number
  metadata?: Record<string, unknown>
  correlationId?: string
}

export async function createWorkflow(
  db: Kysely<EventFlowDatabase>,
  params: CreateWorkflowParams,
): Promise<Selectable<WorkflowsTable>> {
  return await db
    .insertInto('workflows')
    .values({
      tenant_id: params.tenantId,
      name: params.name,
      version: params.version,
      status: 'created',
      current_seq: 0,
      metadata: params.metadata ?? {},
      correlation_id: params.correlationId ?? null,
    })
    .returningAll()
    .executeTakeFirstOrThrow()
}

export async function getWorkflow(
  db: Kysely<EventFlowDatabase>,
  workflowId: string,
): Promise<Selectable<WorkflowsTable> | undefined> {
  return await db
    .selectFrom('workflows')
    .selectAll()
    .where('id', '=', workflowId)
    .executeTakeFirst()
}

export async function updateWorkflowStatus(
  db: Kysely<EventFlowDatabase>,
  workflowId: string,
  status: string,
): Promise<void> {
  await db
    .updateTable('workflows')
    .set({ status, updated_at: sql`now()` })
    .where('id', '=', workflowId)
    .execute()
}

export async function updateWorkflowSeq(
  db: Kysely<EventFlowDatabase>,
  workflowId: string,
  newSeq: number,
): Promise<void> {
  await db
    .updateTable('workflows')
    .set({ current_seq: newSeq, updated_at: sql`now()` })
    .where('id', '=', workflowId)
    .execute()
}

export async function getWorkflowsByStatus(
  db: Kysely<EventFlowDatabase>,
  tenantId: string,
  status: string,
  limit = 100,
): Promise<Selectable<WorkflowsTable>[]> {
  return await db
    .selectFrom('workflows')
    .selectAll()
    .where('tenant_id', '=', tenantId)
    .where('status', '=', status)
    .orderBy('created_at', 'asc')
    .limit(limit)
    .execute()
}
