import type { PostgresStore } from '@eventflow/postgres'
import { firePendingTimers } from './timer.js'

export interface SchedulerConfig { pollIntervalMs: number }
const DEFAULT_CONFIG: SchedulerConfig = { pollIntervalMs: 1000 }

export interface Scheduler { start(): void; stop(): void }

export function createScheduler(store: PostgresStore, config: Partial<SchedulerConfig> = {}): Scheduler {
  const resolved = { ...DEFAULT_CONFIG, ...config }
  let timer: ReturnType<typeof setInterval> | null = null
  let running = false
  return {
    start() {
      if (running) return
      running = true
      const poll = async () => {
        if (!running) return
        try {
          const fired = await firePendingTimers(store)
          if (fired > 0) console.log(`Fired ${fired} scheduled events`)
        } catch (err) { console.error('Scheduler error:', err) }
      }
      poll().catch(console.error)
      timer = setInterval(() => poll().catch(console.error), resolved.pollIntervalMs)
    },
    stop() {
      running = false
      if (timer) { clearInterval(timer); timer = null }
    },
  }
}
