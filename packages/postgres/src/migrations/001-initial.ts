import type { Kysely } from 'kysely'
import { sql } from 'kysely'

export async function up(db: Kysely<unknown>): Promise<void> {
  // Enable uuid generation
  await sql`CREATE EXTENSION IF NOT EXISTS "pgcrypto"`.execute(db)

  // workflows
  await db.schema
    .createTable('workflows')
    .addColumn('id', 'uuid', (col) => col.primaryKey().defaultTo(sql`gen_random_uuid()`))
    .addColumn('tenant_id', 'uuid', (col) => col.notNull())
    .addColumn('name', 'text', (col) => col.notNull())
    .addColumn('version', 'integer', (col) => col.notNull().defaultTo(1))
    .addColumn('status', 'text', (col) => col.notNull().defaultTo('created'))
    .addColumn('current_seq', 'bigint', (col) => col.notNull().defaultTo(0))
    .addColumn('metadata', 'jsonb', (col) => col.defaultTo(sql`'{}'::jsonb`))
    .addColumn('correlation_id', 'uuid')
    .addColumn('created_at', 'timestamptz', (col) => col.notNull().defaultTo(sql`now()`))
    .addColumn('updated_at', 'timestamptz', (col) => col.notNull().defaultTo(sql`now()`))
    .execute()

  await db.schema.createIndex('idx_workflows_tenant_status').on('workflows').columns(['tenant_id', 'status']).execute()
  await db.schema.createIndex('idx_workflows_correlation').on('workflows').column('correlation_id').where('correlation_id', 'is not', null).execute()
  await db.schema.createIndex('idx_workflows_name').on('workflows').columns(['tenant_id', 'name']).execute()

  // workflow_events
  await db.schema
    .createTable('workflow_events')
    .addColumn('id', 'uuid', (col) => col.primaryKey().defaultTo(sql`gen_random_uuid()`))
    .addColumn('workflow_id', 'uuid', (col) => col.notNull().references('workflows.id'))
    .addColumn('tenant_id', 'uuid', (col) => col.notNull())
    .addColumn('type', 'text', (col) => col.notNull())
    .addColumn('version', 'integer', (col) => col.notNull().defaultTo(1))
    .addColumn('sequence', 'bigint', (col) => col.notNull())
    .addColumn('global_sequence', 'bigserial')
    .addColumn('payload', 'jsonb', (col) => col.notNull().defaultTo(sql`'{}'::jsonb`))
    .addColumn('metadata', 'jsonb', (col) => col.defaultTo(sql`'{}'::jsonb`))
    .addColumn('causation_id', 'uuid')
    .addColumn('correlation_id', 'uuid')
    .addColumn('created_at', 'timestamptz', (col) => col.notNull().defaultTo(sql`now()`))
    .addUniqueConstraint('uq_workflow_events_seq', ['workflow_id', 'sequence'])
    .execute()

  await db.schema.createIndex('idx_events_workflow_seq').on('workflow_events').columns(['workflow_id', 'sequence']).execute()
  await db.schema.createIndex('idx_events_global').on('workflow_events').column('global_sequence').execute()
  await db.schema.createIndex('idx_events_type').on('workflow_events').columns(['tenant_id', 'type']).execute()
  await db.schema.createIndex('idx_events_correlation').on('workflow_events').column('correlation_id').where('correlation_id', 'is not', null).execute()

  // workflow_snapshots
  await db.schema
    .createTable('workflow_snapshots')
    .addColumn('id', 'uuid', (col) => col.primaryKey().defaultTo(sql`gen_random_uuid()`))
    .addColumn('workflow_id', 'uuid', (col) => col.notNull().references('workflows.id'))
    .addColumn('tenant_id', 'uuid', (col) => col.notNull())
    .addColumn('sequence', 'bigint', (col) => col.notNull())
    .addColumn('state', 'jsonb', (col) => col.notNull())
    .addColumn('version', 'integer', (col) => col.notNull().defaultTo(1))
    .addColumn('created_at', 'timestamptz', (col) => col.notNull().defaultTo(sql`now()`))
    .addUniqueConstraint('uq_workflow_snapshots_seq', ['workflow_id', 'sequence'])
    .execute()

  // handler_executions
  await db.schema
    .createTable('handler_executions')
    .addColumn('id', 'uuid', (col) => col.primaryKey().defaultTo(sql`gen_random_uuid()`))
    .addColumn('workflow_id', 'uuid', (col) => col.notNull().references('workflows.id'))
    .addColumn('tenant_id', 'uuid', (col) => col.notNull())
    .addColumn('event_id', 'uuid', (col) => col.notNull().references('workflow_events.id'))
    .addColumn('handler_name', 'text', (col) => col.notNull())
    .addColumn('idempotency_key', 'text', (col) => col.notNull().unique())
    .addColumn('status', 'text', (col) => col.notNull().defaultTo('completed'))
    .addColumn('result', 'jsonb')
    .addColumn('error', 'jsonb')
    .addColumn('attempts', 'integer', (col) => col.notNull().defaultTo(1))
    .addColumn('executed_at', 'timestamptz', (col) => col.notNull().defaultTo(sql`now()`))
    .execute()

  await db.schema.createIndex('idx_handler_exec_workflow').on('handler_executions').columns(['workflow_id', 'event_id']).execute()

  // workflow_locks
  await db.schema
    .createTable('workflow_locks')
    .addColumn('workflow_id', 'uuid', (col) => col.primaryKey().references('workflows.id'))
    .addColumn('worker_id', 'text', (col) => col.notNull())
    .addColumn('locked_at', 'timestamptz', (col) => col.notNull().defaultTo(sql`now()`))
    .addColumn('expires_at', 'timestamptz', (col) => col.notNull())
    .addColumn('heartbeat_at', 'timestamptz', (col) => col.notNull().defaultTo(sql`now()`))
    .execute()

  await db.schema.createIndex('idx_locks_expires').on('workflow_locks').column('expires_at').execute()

  // scheduled_events
  await db.schema
    .createTable('scheduled_events')
    .addColumn('id', 'uuid', (col) => col.primaryKey().defaultTo(sql`gen_random_uuid()`))
    .addColumn('workflow_id', 'uuid', (col) => col.notNull().references('workflows.id'))
    .addColumn('tenant_id', 'uuid', (col) => col.notNull())
    .addColumn('event_type', 'text', (col) => col.notNull())
    .addColumn('payload', 'jsonb', (col) => col.notNull().defaultTo(sql`'{}'::jsonb`))
    .addColumn('scheduled_for', 'timestamptz', (col) => col.notNull())
    .addColumn('status', 'text', (col) => col.notNull().defaultTo('pending'))
    .addColumn('cron_expr', 'text')
    .addColumn('created_at', 'timestamptz', (col) => col.notNull().defaultTo(sql`now()`))
    .addColumn('fired_at', 'timestamptz')
    .execute()

  await sql`CREATE INDEX idx_scheduled_pending ON scheduled_events(status, scheduled_for) WHERE status = 'pending'`.execute(db)
  await db.schema.createIndex('idx_scheduled_workflow').on('scheduled_events').column('workflow_id').execute()

  // workflow_projections
  await db.schema
    .createTable('workflow_projections')
    .addColumn('id', 'uuid', (col) => col.primaryKey().defaultTo(sql`gen_random_uuid()`))
    .addColumn('tenant_id', 'uuid', (col) => col.notNull())
    .addColumn('projection_name', 'text', (col) => col.notNull())
    .addColumn('last_global_seq', 'bigint', (col) => col.notNull().defaultTo(0))
    .addColumn('state', 'jsonb', (col) => col.notNull().defaultTo(sql`'{}'::jsonb`))
    .addColumn('version', 'integer', (col) => col.notNull().defaultTo(1))
    .addColumn('updated_at', 'timestamptz', (col) => col.notNull().defaultTo(sql`now()`))
    .addUniqueConstraint('uq_workflow_projections', ['tenant_id', 'projection_name'])
    .execute()

  // dead_letter_events
  await db.schema
    .createTable('dead_letter_events')
    .addColumn('id', 'uuid', (col) => col.primaryKey().defaultTo(sql`gen_random_uuid()`))
    .addColumn('workflow_id', 'uuid', (col) => col.notNull())
    .addColumn('tenant_id', 'uuid', (col) => col.notNull())
    .addColumn('event_id', 'uuid')
    .addColumn('handler_name', 'text', (col) => col.notNull())
    .addColumn('error', 'jsonb', (col) => col.notNull())
    .addColumn('attempts', 'integer', (col) => col.notNull())
    .addColumn('max_attempts', 'integer', (col) => col.notNull())
    .addColumn('payload', 'jsonb', (col) => col.notNull())
    .addColumn('created_at', 'timestamptz', (col) => col.notNull().defaultTo(sql`now()`))
    .execute()

  await db.schema.createIndex('idx_dead_letter_tenant').on('dead_letter_events').column('tenant_id').execute()

  // workflow_execution_history
  await db.schema
    .createTable('workflow_execution_history')
    .addColumn('id', 'uuid', (col) => col.primaryKey().defaultTo(sql`gen_random_uuid()`))
    .addColumn('workflow_id', 'uuid', (col) => col.notNull().references('workflows.id'))
    .addColumn('tenant_id', 'uuid', (col) => col.notNull())
    .addColumn('event_id', 'uuid', (col) => col.references('workflow_events.id'))
    .addColumn('reactor_name', 'text')
    .addColumn('effects', 'jsonb', (col) => col.notNull().defaultTo(sql`'[]'::jsonb`))
    .addColumn('status', 'text', (col) => col.notNull())
    .addColumn('error', 'jsonb')
    .addColumn('worker_id', 'text', (col) => col.notNull())
    .addColumn('duration_ms', 'integer')
    .addColumn('attempt', 'integer', (col) => col.notNull().defaultTo(1))
    .addColumn('started_at', 'timestamptz', (col) => col.notNull().defaultTo(sql`now()`))
    .addColumn('completed_at', 'timestamptz')
    .execute()

  await db.schema.createIndex('idx_exec_history_workflow').on('workflow_execution_history').column('workflow_id').execute()
  await sql`CREATE INDEX idx_exec_history_status ON workflow_execution_history(status) WHERE status != 'completed'`.execute(db)

  // LISTEN/NOTIFY function for event append
  await sql`
    CREATE OR REPLACE FUNCTION notify_workflow_ready()
    RETURNS TRIGGER AS $$
    BEGIN
      PERFORM pg_notify('eventflow_workflow_ready', NEW.workflow_id::text);
      RETURN NEW;
    END;
    $$ LANGUAGE plpgsql
  `.execute(db)

  await sql`
    CREATE TRIGGER trg_workflow_events_notify
    AFTER INSERT ON workflow_events
    FOR EACH ROW EXECUTE FUNCTION notify_workflow_ready()
  `.execute(db)
}

export async function down(db: Kysely<unknown>): Promise<void> {
  await sql`DROP TRIGGER IF EXISTS trg_workflow_events_notify ON workflow_events`.execute(db)
  await sql`DROP FUNCTION IF EXISTS notify_workflow_ready()`.execute(db)

  const tables = [
    'workflow_execution_history',
    'dead_letter_events',
    'workflow_projections',
    'scheduled_events',
    'workflow_locks',
    'handler_executions',
    'workflow_snapshots',
    'workflow_events',
    'workflows',
  ]
  for (const table of tables) {
    await db.schema.dropTable(table).ifExists().cascade().execute()
  }
}
