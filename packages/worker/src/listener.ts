import { createNotifyListener, type NotifyListener } from '@eventflow/postgres'

export interface WorkerListener {
  start(): Promise<void>
  stop(): Promise<void>
  onWorkflowReady(handler: (workflowId: string) => void): void
}

export function createWorkerListener(connectionString: string): WorkerListener {
  const listener = createNotifyListener(connectionString)
  return {
    async start() { await listener.start() },
    async stop() { await listener.stop() },
    onWorkflowReady(handler) { listener.onNotification(handler) },
  }
}
