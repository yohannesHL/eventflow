# @eventflow/postgres

> PostgreSQL event store, migrations, and LISTEN/NOTIFY for EventFlow

## Installation

```bash
pnpm add @eventflow/postgres
```

## Overview

`@eventflow/postgres` provides a production-ready event store implementation on PostgreSQL. It includes schema migrations, optimistic locking, LISTEN/NOTIFY for real-time updates, and modular query builders.

## Key Concepts

### Event Store

Append-only storage of workflow events with optimistic concurrency control via sequence numbers.

### LISTEN/NOTIFY

PostgreSQL's pub/sub mechanism notifies workers when workflows are ready to process, eliminating the need for polling.

### Migrations

Versioned schema migrations for workflows, events, snapshots, locks, scheduled events, and projections.

### Query Modules

Organized query builders for workflows, events, snapshots, locks, handler executions, dead letters, and scheduled events.

## API Reference

### `createDatabase(options)`

Create a database connection pool.

```typescript
import { createDatabase } from '@eventflow/postgres'

const db = await createDatabase({
  host: 'localhost',
  port: 5432,
  database: 'eventflow',
  user: 'postgres',
  password: 'postgres',
  max: 20, // Max pool connections
})

// Use raw SQL
const result = await db.query('SELECT version FROM schema_migrations')

// Close pool
await db.close()
```

**Parameters:**
- `options` (CreateDatabaseOptions):
  - `host` (string): Database host
  - `port` (number): Database port
  - `database` (string): Database name
  - `user` (string): Username
  - `password` (string): Password
  - `max?` (number): Max pool size (default: 20)
  - `ssl?` (boolean | object): SSL configuration

**Returns:** `Promise<EventFlowDatabase>` with `query()` and `close()` methods

### `createPostgresStore(db)`

Create an event store with full CRUD operations.

```typescript
import { createPostgresStore } from '@eventflow/postgres'

const store = createPostgresStore(db)

// Create workflow
await store.createWorkflow({
  workflowId: 'wf-123',
  workflowName: 'order',
  tenantId: 'tenant-1',
  status: 'active',
})

// Append events
await store.appendEvents('wf-123', [
  { type: 'ORDER_PLACED', payload: { orderId: '456' } },
  { type: 'PAYMENT_RECEIVED', payload: { amount: 99.99 } },
])

// Get events
const events = await store.getEvents('wf-123')

// Get workflow
const workflow = await store.getWorkflow('wf-123')
```

**Parameters:**
- `db` (EventFlowDatabase): Database connection

**Returns:** `PostgresStore` with methods:
- `createWorkflow(data)` — Insert new workflow
- `getWorkflow(id)` — Fetch workflow by ID
- `updateWorkflow(id, updates)` — Update workflow fields
- `appendEvents(workflowId, events)` — Append events (with concurrency check)
- `getEvents(workflowId, options?)` — Fetch events with filters
- `saveSnapshot(workflowId, state, sequence)` — Save state snapshot
- `getLatestSnapshot(workflowId)` — Fetch most recent snapshot
- `acquireLock(workflowId, workerId, ttl)` — Acquire workflow lock
- `releaseLock(workflowId, workerId)` — Release lock
- `scheduleEvent(workflowId, event, runAt)` — Schedule future event
- `getPendingScheduledEvents(before)` — Fetch due scheduled events
- ... and more

### `runMigrations(db)`

Run all pending schema migrations.

```typescript
import { runMigrations } from '@eventflow/postgres'

await runMigrations(db)
console.log('Database schema up to date')
```

**Parameters:**
- `db` (EventFlowDatabase): Database connection

**Returns:** `Promise<void>`

### `rollbackMigrations(db, steps?)`

Roll back migrations (for development/testing).

```typescript
import { rollbackMigrations } from '@eventflow/postgres'

await rollbackMigrations(db, 2) // Roll back 2 migrations
```

**Parameters:**
- `db` (EventFlowDatabase): Database connection
- `steps?` (number): Number of migrations to roll back (default: 1)

**Returns:** `Promise<void>`

### `createNotifyListener(db, channel, callback)`

Listen for PostgreSQL NOTIFY messages.

```typescript
import { createNotifyListener, WORKFLOW_READY_CHANNEL } from '@eventflow/postgres'

const listener = await createNotifyListener(
  db,
  WORKFLOW_READY_CHANNEL,
  async (payload) => {
    const { workflowId, tenantId } = JSON.parse(payload)
    console.log(`Workflow ${workflowId} ready in tenant ${tenantId}`)
    // Process workflow...
  }
)

// Stop listening
await listener.stop()
```

**Parameters:**
- `db` (EventFlowDatabase): Database connection
- `channel` (string): Channel name (e.g., `WORKFLOW_READY_CHANNEL`)
- `callback` (function): Handler for notifications

**Returns:** `Promise<NotifyListener>` with `stop()` method

### `notifyWorkflowReady(db, workflowId, tenantId)`

Send a NOTIFY message to wake up workers.

```typescript
import { notifyWorkflowReady } from '@eventflow/postgres'

await notifyWorkflowReady(db, 'wf-123', 'tenant-1')
// Workers listening on WORKFLOW_READY_CHANNEL will be notified
```

**Parameters:**
- `db` (EventFlowDatabase): Database connection
- `workflowId` (string): Workflow ID
- `tenantId` (string): Tenant ID

**Returns:** `Promise<void>`

### Query Modules

Advanced query builders for direct database access.

```typescript
import { 
  workflowQueries, 
  eventQueries, 
  snapshotQueries,
  lockQueries,
  handlerQueries,
  deadLetterQueries,
  scheduledQueries,
} from '@eventflow/postgres'

// Count workflows by tenant
const count = await workflowQueries.countByTenant(db, 'tenant-1')

// Get events by type
const events = await eventQueries.getByType(db, 'wf-123', 'ORDER_PLACED')

// Get snapshot at sequence
const snapshot = await snapshotQueries.getAtSequence(db, 'wf-123', 500)

// Check lock status
const lock = await lockQueries.getLock(db, 'wf-123')

// Get recent handler executions
const executions = await handlerQueries.getRecentExecutions(db, 'wf-123', 10)

// Query dead letter queue
const deadLetters = await deadLetterQueries.getByWorkflow(db, 'wf-123')

// Get overdue scheduled events
const overdue = await scheduledQueries.getOverdueEvents(db, new Date())
```

## Usage Example

### Complete Setup

```typescript
import { 
  createDatabase, 
  createPostgresStore, 
  runMigrations,
  createNotifyListener,
  WORKFLOW_READY_CHANNEL,
} from '@eventflow/postgres'

// 1. Connect to database
const db = await createDatabase({
  host: process.env.DB_HOST || 'localhost',
  port: 5432,
  database: 'eventflow',
  user: 'postgres',
  password: process.env.DB_PASSWORD,
})

// 2. Run migrations
await runMigrations(db)

// 3. Create store
const store = createPostgresStore(db)

// 4. Set up NOTIFY listener
const listener = await createNotifyListener(
  db,
  WORKFLOW_READY_CHANNEL,
  async (payload) => {
    const { workflowId } = JSON.parse(payload)
    console.log(`Processing workflow ${workflowId}`)
    // Worker will process this workflow
  }
)

// 5. Create and dispatch workflow
await store.createWorkflow({
  workflowId: 'order-123',
  workflowName: 'order',
  tenantId: 'acme-corp',
  status: 'active',
})

await store.appendEvents('order-123', [
  { type: 'ORDER_PLACED', payload: { items: ['SKU-A', 'SKU-B'] } },
])

// Cleanup
process.on('SIGTERM', async () => {
  await listener.stop()
  await db.close()
})
```

### Event Appending with Optimistic Locking

```typescript
import { createPostgresStore } from '@eventflow/postgres'
import { ConcurrencyError } from '@eventflow/core'

const store = createPostgresStore(db)

try {
  await store.appendEvents('wf-123', [
    { type: 'STATUS_UPDATED', payload: { status: 'shipped' } },
  ], {
    expectedSequence: 42, // Ensure we're appending to sequence 42
  })
} catch (err) {
  if (err instanceof ConcurrencyError) {
    console.error('Concurrent modification detected — retry')
  }
  throw err
}
```

### Scheduled Events

```typescript
import { createPostgresStore } from '@eventflow/postgres'

const store = createPostgresStore(db)

// Schedule event for future
await store.scheduleEvent(
  'wf-123',
  { type: 'REMINDER_DUE', payload: { text: 'Follow up' } },
  new Date(Date.now() + 86400000) // 24 hours
)

// Process pending scheduled events
const pending = await store.getPendingScheduledEvents(new Date())
for (const scheduled of pending) {
  await store.appendEvents(scheduled.workflowId, [scheduled.event])
  await store.deleteScheduledEvent(scheduled.id)
}
```

## TypeScript Support

All types are fully exported:

```typescript
import type {
  EventFlowDatabase,
  CreateDatabaseOptions,
  PostgresStore,
  NotifyListener,
} from '@eventflow/postgres'
```

---

**Part of [EventFlow](../../README.md)** — Event-sourced workflow orchestration on PostgreSQL
