import type { Kysely, Selectable } from 'kysely'
import type { EventFlowDatabase, WorkflowSnapshotsTable } from '../database.js'

export async function loadSnapshot(
  db: Kysely<EventFlowDatabase>,
  workflowId: string,
): Promise<Selectable<WorkflowSnapshotsTable> | undefined> {
  return await db
    .selectFrom('workflow_snapshots')
    .selectAll()
    .where('workflow_id', '=', workflowId)
    .orderBy('sequence', 'desc')
    .limit(1)
    .executeTakeFirst()
}

export async function saveSnapshot(
  db: Kysely<EventFlowDatabase>,
  params: {
    workflowId: string
    tenantId: string
    sequence: number
    state: Record<string, unknown>
    version: number
  },
): Promise<Selectable<WorkflowSnapshotsTable>> {
  return await db
    .insertInto('workflow_snapshots')
    .values({
      workflow_id: params.workflowId,
      tenant_id: params.tenantId,
      sequence: params.sequence,
      state: params.state,
      version: params.version,
    })
    .onConflict((oc) =>
      oc.columns(['workflow_id', 'sequence']).doNothing(),
    )
    .returningAll()
    .executeTakeFirstOrThrow()
}
