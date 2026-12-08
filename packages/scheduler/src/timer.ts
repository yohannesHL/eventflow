import type { PostgresStore } from '@eventflow/postgres'

export async function firePendingTimers(store: PostgresStore): Promise<number> {
  const pending = await store.getPendingScheduled(100)
  let fired = 0
  for (const scheduled of pending) {
    try {
      const workflow = await store.getWorkflow(scheduled.workflow_id)
      if (!workflow) { await store.markFired(scheduled.id); continue }
      await store.appendEvents({
        workflowId: scheduled.workflow_id,
        tenantId: scheduled.tenant_id,
        events: [{
          type: scheduled.event_type,
          payload: scheduled.payload as Record<string, unknown>,
          metadata: { scheduledEventId: scheduled.id, firedAt: new Date().toISOString() },
        }],
        expectedSeq: Number(workflow.current_seq),
      })
      await store.markFired(scheduled.id)
      fired++
    } catch (err) { console.error(`Failed to fire scheduled event ${scheduled.id}:`, err) }
  }
  return fired
}
