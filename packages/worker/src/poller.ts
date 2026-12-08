export interface Poller {
  start(): void
  stop(): void
}

export function createPoller(fn: () => Promise<void>, intervalMs: number): Poller {
  let timer: ReturnType<typeof setInterval> | null = null
  return {
    start() {
      if (timer) return
      fn().catch(console.error)
      timer = setInterval(() => { fn().catch(console.error) }, intervalMs)
    },
    stop() {
      if (timer) { clearInterval(timer); timer = null }
    },
  }
}
