import type { WorkflowDefinition } from '@eventflow/core'
import type { PostgresStore } from '@eventflow/postgres'
import { resolveConfig, type WorkerConfig } from './config.js'
import { processWorkflow } from './processor.js'
import { createPoller } from './poller.js'
import { createWorkerListener, type WorkerListener } from './listener.js'
import { onShutdown } from './shutdown.js'

export interface WorkflowRegistry {
  [workflowName: string]: WorkflowDefinition
}

export interface CreateWorkerOptions {
  store: PostgresStore
  workflows: WorkflowRegistry
  config?: Partial<WorkerConfig>
}

export interface Worker {
  start(): Promise<void>
  stop(): Promise<void>
  readonly workerId: string
}

export function createWorker(options: CreateWorkerOptions): Worker {
  const config = resolveConfig(options.config ?? {})
  const { store, workflows } = options
  const activeProcessing = new Set<string>()
  let running = false
  let listener: WorkerListener | null = null

  async function processReadyWorkflows(): Promise<void> {
    if (!running) return
    const readyWorkflows = await store.db
      .selectFrom('workflows')
      .selectAll()
      .where('status', 'in', ['created', 'running'])
      .where('id', 'not in',
        store.db.selectFrom('workflow_locks')
          .select('workflow_id')
          .where('expires_at', '>', new Date())
      )
      .limit(config.concurrency - activeProcessing.size)
      .execute()

    for (const wf of readyWorkflows) {
      if (activeProcessing.size >= config.concurrency) break
      if (activeProcessing.has(wf.id)) continue
      const workflowDef = workflows[wf.name]
      if (!workflowDef) { console.warn(`No workflow definition found for: ${wf.name}`); continue }
      activeProcessing.add(wf.id)

      void (async () => {
        try {
          const locked = await store.acquireLock(wf.id, config.workerId!, config.lockTtlMs)
          if (!locked) return
          if (wf.status === 'created') { await store.updateWorkflowStatus(wf.id, 'running') }
          await processWorkflow(store, workflowDef, wf.id, wf.tenant_id, config.workerId!, {
            maxRetryAttempts: config.maxRetryAttempts,
            snapshotEvery: config.snapshotEvery,
          })
        } catch (err) {
          console.error(`Error processing workflow ${wf.id}:`, err)
        } finally {
          await store.releaseLock(wf.id, config.workerId!).catch(() => {})
          activeProcessing.delete(wf.id)
        }
      })()
    }
  }

  const poller = createPoller(processReadyWorkflows, config.pollIntervalMs)

  return {
    workerId: config.workerId!,
    async start() {
      running = true
      if (config.enableNotify && config.connectionString) {
        listener = createWorkerListener(config.connectionString)
        listener.onWorkflowReady(() => { if (running) processReadyWorkflows().catch(console.error) })
        await listener.start()
      }
      poller.start()
      onShutdown(async () => { await this.stop() })
    },
    async stop() {
      running = false
      poller.stop()
      if (listener) { await listener.stop() }
      const deadline = Date.now() + 10_000
      while (activeProcessing.size > 0 && Date.now() < deadline) {
        await new Promise((r) => setTimeout(r, 100))
      }
      for (const wfId of activeProcessing) {
        await store.releaseLock(wfId, config.workerId!).catch(() => {})
      }
    },
  }
}
