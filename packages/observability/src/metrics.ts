export const METRICS = {
  EVENTS_APPENDED: 'eventflow.events.appended',
  REACTORS_EXECUTED: 'eventflow.reactors.executed',
  REACTORS_DURATION_MS: 'eventflow.reactors.duration_ms',
  WORKERS_ACTIVE: 'eventflow.workers.active',
  PROJECTIONS_LAG: 'eventflow.projections.lag',
  DEAD_LETTERS_COUNT: 'eventflow.dead_letters.count',
  WORKFLOWS_ACTIVE: 'eventflow.workflows.active',
  SNAPSHOTS_CREATED: 'eventflow.snapshots.created',
  TIMERS_FIRED: 'eventflow.timers.fired',
} as const
