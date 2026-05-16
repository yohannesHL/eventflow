import { Kysely, PostgresDialect } from 'kysely'
import pg from 'pg'

export interface WorkflowsTable {
  id: string
  tenant_id: string
  name: string
  version: number
  status: string
  current_seq: number
  metadata: Record<string, unknown>
  correlation_id: string | null
  created_at: Date
  updated_at: Date
}

export interface WorkflowEventsTable {
  id: string
  workflow_id: string
  tenant_id: string
  type: string
  version: number
  sequence: number
  global_sequence: number
  payload: Record<string, unknown>
  metadata: Record<string, unknown>
  causation_id: string | null
  correlation_id: string | null
  created_at: Date
}

export interface WorkflowSnapshotsTable {
  id: string
  workflow_id: string
  tenant_id: string
  sequence: number
  state: Record<string, unknown>
  version: number
  created_at: Date
}

export interface HandlerExecutionsTable {
  id: string
  workflow_id: string
  tenant_id: string
  event_id: string
  handler_name: string
  idempotency_key: string
  status: string
  result: Record<string, unknown> | null
  error: Record<string, unknown> | null
  attempts: number
  executed_at: Date
}

export interface WorkflowLocksTable {
  workflow_id: string
  worker_id: string
  locked_at: Date
  expires_at: Date
  heartbeat_at: Date
}

export interface ScheduledEventsTable {
  id: string
  workflow_id: string
  tenant_id: string
  event_type: string
  payload: Record<string, unknown>
  scheduled_for: Date
  status: string
  cron_expr: string | null
  created_at: Date
  fired_at: Date | null
}

export interface WorkflowProjectionsTable {
  id: string
  tenant_id: string
  projection_name: string
  last_global_seq: number
  state: Record<string, unknown>
  version: number
  updated_at: Date
}

export interface DeadLetterEventsTable {
  id: string
  workflow_id: string
  tenant_id: string
  event_id: string | null
  handler_name: string
  error: Record<string, unknown>
  attempts: number
  max_attempts: number
  payload: Record<string, unknown>
  created_at: Date
}

export interface WorkflowExecutionHistoryTable {
  id: string
  workflow_id: string
  tenant_id: string
  event_id: string | null
  reactor_name: string | null
  effects: Record<string, unknown>[]
  status: string
  error: Record<string, unknown> | null
  worker_id: string
  duration_ms: number | null
  attempt: number
  started_at: Date
  completed_at: Date | null
}

export interface EventFlowDatabase {
  workflows: WorkflowsTable
  workflow_events: WorkflowEventsTable
  workflow_snapshots: WorkflowSnapshotsTable
  handler_executions: HandlerExecutionsTable
  workflow_locks: WorkflowLocksTable
  scheduled_events: ScheduledEventsTable
  workflow_projections: WorkflowProjectionsTable
  dead_letter_events: DeadLetterEventsTable
  workflow_execution_history: WorkflowExecutionHistoryTable
}

export interface CreateDatabaseOptions {
  connectionString?: string
  host?: string
  port?: number
  database?: string
  user?: string
  password?: string
  pool?: {
    min?: number
    max?: number
  }
}

export function createDatabase(options: CreateDatabaseOptions): Kysely<EventFlowDatabase> {
  const pool = options.connectionString
    ? new pg.Pool({ connectionString: options.connectionString, min: options.pool?.min ?? 2, max: options.pool?.max ?? 10 })
    : new pg.Pool({
        host: options.host ?? 'localhost',
        port: options.port ?? 5432,
        database: options.database ?? 'eventflow',
        user: options.user ?? 'postgres',
        password: options.password ?? 'postgres',
        min: options.pool?.min ?? 2,
        max: options.pool?.max ?? 10,
      })

  return new Kysely<EventFlowDatabase>({
    dialect: new PostgresDialect({ pool }),
  })
}
