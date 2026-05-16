export type ShutdownHandler = () => Promise<void>

export function onShutdown(handler: ShutdownHandler): void {
  const signals: NodeJS.Signals[] = ['SIGINT', 'SIGTERM']
  let shutdownInProgress = false
  for (const sig of signals) {
    process.on(sig, async () => {
      if (shutdownInProgress) return
      shutdownInProgress = true
      console.log(`Received ${sig}, shutting down gracefully...`)
      try { await handler() } catch (err) { console.error('Shutdown error:', err) }
      process.exit(0)
    })
  }
}
