import type { PostgresStore } from '@eventflow/postgres'

export interface TimelineEntry {
  type: 'event' | 'reactor_execution' | 'signal' | 'scheduled'
  timestamp: Date
  eventType: string
  sequence?: number
  reactorName?: string
  status?: string
  durationMs?: number
  effects?: Record<string, unknown>[]
  error?: Record<string, unknown>
}

export async function getTimeline(store: PostgresStore, workflowId: string): Promise<TimelineEntry[]> {
  const entries: TimelineEntry[] = []
  const events = await store.loadEvents(workflowId, 0)
  for (const event of events) {
    entries.push({
      type: event.type.startsWith('signal:') ? 'signal' : 'event',
      timestamp: event.created_at,
      eventType: event.type,
      sequence: Number(event.sequence),
    })
  }
  const execHistory = await store.db
    .selectFrom('workflow_execution_history')
    .selectAll()
    .where('workflow_id', '=', workflowId)
    .orderBy('started_at', 'asc')
    .execute()
  for (const exec of execHistory) {
    entries.push({
      type: 'reactor_execution',
      timestamp: exec.started_at,
      eventType: exec.reactor_name ?? 'unknown',
      reactorName: exec.reactor_name ?? undefined,
      status: exec.status,
      durationMs: exec.duration_ms ?? undefined,
      effects: exec.effects as Record<string, unknown>[],
      error: exec.error ?? undefined,
    })
  }
  entries.sort((a, b) => a.timestamp.getTime() - b.timestamp.getTime())
  return entries
}
