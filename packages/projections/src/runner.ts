import type { EventEnvelope } from '@eventflow/core'
import type { PostgresStore } from '@eventflow/postgres'
import type { ProjectionDefinition } from './projection.js'
import { applyEvent } from './projection.js'
import { loadCheckpoint, saveCheckpoint } from './checkpoint.js'

export interface ProjectionRunnerConfig { tenantId: string; pollIntervalMs: number; batchSize: number; checkpointEvery: number }
const DEFAULT_CONFIG: ProjectionRunnerConfig = { tenantId: '', pollIntervalMs: 1000, batchSize: 100, checkpointEvery: 100 }

export interface ProjectionRunner { start(): void; stop(): void; getState<TState>(): TState }

export function createProjectionRunner<TState>(
  store: PostgresStore,
  projection: ProjectionDefinition<TState>,
  config: Partial<ProjectionRunnerConfig> & { tenantId: string },
): ProjectionRunner {
  const resolved = { ...DEFAULT_CONFIG, ...config }
  let state: TState = projection.init()
  let lastGlobalSeq = 0
  let eventsSinceCheckpoint = 0
  let timer: ReturnType<typeof setInterval> | null = null
  let running = false

  async function processBatch(): Promise<void> {
    if (!running) return
    const events = await store.loadEventsByGlobalSequence(lastGlobalSeq, resolved.batchSize)
    if (events.length === 0) return
    for (const event of events) {
      state = applyEvent(projection, state, event as unknown as EventEnvelope)
      lastGlobalSeq = Number(event.global_sequence)
      eventsSinceCheckpoint++
    }
    if (eventsSinceCheckpoint >= resolved.checkpointEvery) {
      await saveCheckpoint(store, resolved.tenantId, projection.name, lastGlobalSeq, state as Record<string, unknown>, projection.version)
      eventsSinceCheckpoint = 0
    }
  }

  return {
    async start() {
      running = true
      const checkpoint = await loadCheckpoint(store, resolved.tenantId, projection.name)
      if (checkpoint) { state = checkpoint.state as TState; lastGlobalSeq = checkpoint.lastGlobalSeq }
      processBatch().catch(console.error)
      timer = setInterval(() => processBatch().catch(console.error), resolved.pollIntervalMs)
    },
    stop() { running = false; if (timer) { clearInterval(timer); timer = null } },
    getState<T>(): T { return state as unknown as T },
  }
}
