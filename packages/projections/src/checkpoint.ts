import type { PostgresStore } from '@eventflow/postgres'

export async function loadCheckpoint(store: PostgresStore, tenantId: string, projectionName: string): Promise<{ lastGlobalSeq: number; state: Record<string, unknown> } | null> {
  const row = await store.db
    .selectFrom('workflow_projections')
    .selectAll()
    .where('tenant_id', '=', tenantId)
    .where('projection_name', '=', projectionName)
    .executeTakeFirst()
  if (!row) return null
  return { lastGlobalSeq: Number(row.last_global_seq), state: row.state }
}

export async function saveCheckpoint(store: PostgresStore, tenantId: string, projectionName: string, lastGlobalSeq: number, state: Record<string, unknown>, version: number): Promise<void> {
  await store.db
    .insertInto('workflow_projections')
    .values({ tenant_id: tenantId, projection_name: projectionName, last_global_seq: lastGlobalSeq, state, version })
    .onConflict((oc) => oc.columns(['tenant_id', 'projection_name']).doUpdateSet({ last_global_seq: lastGlobalSeq, state, version }))
    .execute()
}

export async function resetCheckpoint(store: PostgresStore, tenantId: string, projectionName: string): Promise<void> {
  await store.db.deleteFrom('workflow_projections').where('tenant_id', '=', tenantId).where('projection_name', '=', projectionName).execute()
}
