export interface WorkerConfig {
  workerId?: string
  concurrency: number
  pollIntervalMs: number
  lockTtlMs: number
  heartbeatIntervalMs: number
  enableNotify: boolean
  connectionString?: string
  maxRetryAttempts: number
  snapshotEvery: number
}

export const DEFAULT_WORKER_CONFIG: WorkerConfig = {
  concurrency: 10,
  pollIntervalMs: 5000,
  lockTtlMs: 30_000,
  heartbeatIntervalMs: 10_000,
  enableNotify: true,
  maxRetryAttempts: 3,
  snapshotEvery: 100,
}

export function resolveConfig(partial: Partial<WorkerConfig>): WorkerConfig {
  return {
    ...DEFAULT_WORKER_CONFIG,
    ...partial,
    workerId: partial.workerId ?? `worker-${crypto.randomUUID().slice(0, 8)}`,
  }
}
