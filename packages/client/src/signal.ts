import type { PostgresStore } from '@eventflow/postgres'

export async function sendSignal(
  store: PostgresStore,
  workflowId: string,
  tenantId: string,
  signalName: string,
  payload: unknown,
): Promise<void> {
  const workflow = await store.getWorkflow(workflowId)
  if (!workflow) throw new Error(`Workflow not found: ${workflowId}`)

  await store.appendEvents({
    workflowId,
    tenantId,
    events: [{
      type: `signal:${signalName}`,
      payload: payload as Record<string, unknown>,
      metadata: { signalName, sentAt: new Date().toISOString() },
    }],
    expectedSeq: Number(workflow.current_seq),
  })

  if (workflow.status === 'paused') {
    await store.updateWorkflowStatus(workflowId, 'running')
  }
}

export async function pauseWorkflow(store: PostgresStore, workflowId: string): Promise<void> {
  await store.updateWorkflowStatus(workflowId, 'paused')
}

export async function resumeWorkflow(store: PostgresStore, workflowId: string): Promise<void> {
  await store.updateWorkflowStatus(workflowId, 'running')
}

export async function cancelWorkflow(store: PostgresStore, workflowId: string, tenantId: string): Promise<void> {
  const workflow = await store.getWorkflow(workflowId)
  if (!workflow) throw new Error(`Workflow not found: ${workflowId}`)

  await store.appendEvents({
    workflowId,
    tenantId,
    events: [{ type: 'WORKFLOW_CANCELLED', payload: { cancelledAt: new Date().toISOString() } }],
    expectedSeq: Number(workflow.current_seq),
  })

  await store.updateWorkflowStatus(workflowId, 'cancelled')
  await store.cancelScheduled(workflowId)
}
