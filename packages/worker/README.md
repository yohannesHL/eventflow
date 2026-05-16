# @eventflow/worker

> Background worker daemon with polling, LISTEN/NOTIFY, and workflow processing

## Installation

```bash
pnpm add @eventflow/worker
```

## Overview

`@eventflow/worker` is the execution daemon that processes workflows in the background. It listens for new work via PostgreSQL LISTEN/NOTIFY, acquires locks to prevent concurrent execution, replays events, runs reactors, and interprets effects.

## Key Concepts

### Worker Daemon

A long-running process that polls or listens for workflows ready to process.

### Workflow Registry

A map of workflow names to their definitions. Workers dispatch events to the correct workflow reducer and reactors.

### Locking

Workers use PostgreSQL advisory locks to ensure only one worker processes a workflow at a time.

### Processing Loop

For each workflow: acquire lock → replay events → run reactors → interpret effects → release lock

## API Reference

### `createWorker(options)`

Create and start a worker daemon.

```typescript
import { createWorker } from '@eventflow/worker'
import { createDatabase, createPostgresStore } from '@eventflow/postgres'
import { orderWorkflow, trialWorkflow } from './workflows'

const db = await createDatabase({ /* config */ })
const store = createPostgresStore(db)

const worker = await createWorker({
  store,
  workflows: {
    order: orderWorkflow,
    trial: trialWorkflow,
  },
  config: {
    workerId: 'worker-1',
    pollInterval: '5s',
    lockTtl: '30s',
    maxConcurrency: 10,
  },
})

// Worker is now listening and processing workflows

// Graceful shutdown
process.on('SIGTERM', async () => {
  await worker.stop()
})
```

**Parameters:**
- `options` (CreateWorkerOptions):
  - `store` (PostgresStore): Event store instance
  - `workflows` (WorkflowRegistry): Map of workflow name → definition
  - `config?` (WorkerConfig): Worker configuration
  - `handlers?` (EffectHandlers): Custom effect handlers

**Returns:** `Promise<Worker>` with `stop()` method

### `processWorkflow(workflowId, store, registry, handlers)`

Process a single workflow instance (used internally by worker).

```typescript
import { processWorkflow } from '@eventflow/worker'
import { createPostgresStore } from '@eventflow/postgres'

const store = createPostgresStore(db)

const result = await processWorkflow(
  'wf-123',
  store,
  { order: orderWorkflow },
  effectHandlers
)

if (result.success) {
  console.log('Processed successfully:', result.effectsExecuted, 'effects')
} else {
  console.error('Processing failed:', result.error)
}
```

**Parameters:**
- `workflowId` (string): Workflow instance ID
- `store` (PostgresStore): Event store
- `registry` (WorkflowRegistry): Workflow definitions
- `handlers` (EffectHandlers): Effect interpreters

**Returns:** `Promise<ProcessResult>` with `success`, `effectsExecuted`, `error?`

### `resolveConfig(partial?)`

Merge user config with defaults.

```typescript
import { resolveConfig, DEFAULT_WORKER_CONFIG } from '@eventflow/worker'

const config = resolveConfig({
  workerId: 'worker-2',
  maxConcurrency: 20,
})

console.log(config)
// {
//   workerId: 'worker-2',
//   pollInterval: '5s',      // from default
//   lockTtl: '30s',          // from default
//   maxConcurrency: 20,      // overridden
//   ...
// }
```

**Parameters:**
- `partial?` (Partial<WorkerConfig>): User overrides

**Returns:** `WorkerConfig` — Full config with defaults applied

### `parseDuration(str)`

Parse human-readable duration string to milliseconds.

```typescript
import { parseDuration } from '@eventflow/worker'

parseDuration('5s')    // 5000
parseDuration('1m')    // 60000
parseDuration('2h')    // 7200000
parseDuration('30s')   // 30000
parseDuration('500ms') // 500
```

**Parameters:**
- `str` (string): Duration string (e.g., `'5s'`, `'1m'`, `'2h'`)

**Returns:** `number` — Duration in milliseconds

**Throws:** Error if format is invalid

## Configuration

### WorkerConfig

```typescript
interface WorkerConfig {
  workerId: string            // Unique worker identifier
  pollInterval: string        // Poll frequency (e.g., '5s')
  lockTtl: string            // Lock time-to-live (e.g., '30s')
  maxConcurrency: number     // Max workflows processing in parallel
  batchSize: number          // Max workflows per batch
  enableListen: boolean      // Use LISTEN/NOTIFY (default: true)
  retryBackoff: string       // Retry delay (e.g., '1s')
  maxRetries: number         // Max retry attempts per workflow
}
```

### Default Configuration

```typescript
import { DEFAULT_WORKER_CONFIG } from '@eventflow/worker'

console.log(DEFAULT_WORKER_CONFIG)
// {
//   workerId: 'worker-default',
//   pollInterval: '5s',
//   lockTtl: '30s',
//   maxConcurrency: 10,
//   batchSize: 50,
//   enableListen: true,
//   retryBackoff: '1s',
//   maxRetries: 3,
// }
```

## Usage Example

### Production Worker Setup

```typescript
import { createWorker } from '@eventflow/worker'
import { createDatabase, createPostgresStore, runMigrations } from '@eventflow/postgres'
import { orderWorkflow, trialWorkflow, subscriptionWorkflow } from './workflows'
import { interpretEffects } from '@eventflow/runtime'

async function startWorker() {
  // 1. Connect to database
  const db = await createDatabase({
    host: process.env.DB_HOST,
    port: 5432,
    database: 'eventflow',
    user: process.env.DB_USER,
    password: process.env.DB_PASSWORD,
  })

  // 2. Run migrations
  await runMigrations(db)

  // 3. Create store
  const store = createPostgresStore(db)

  // 4. Define custom effect handlers (optional)
  const handlers = {
    emit: async (effect) => {
      await store.appendEvents(effect.workflowId, [
        { type: effect.eventType, payload: effect.payload },
      ])
    },
    schedule: async (effect) => {
      await store.scheduleEvent(
        effect.workflowId,
        effect.event,
        effect.runAt
      )
    },
    log: async (effect) => {
      console.log(`[${effect.level}]`, effect.message, effect.context)
    },
    // ... other handlers
  }

  // 5. Start worker
  const worker = await createWorker({
    store,
    workflows: {
      order: orderWorkflow,
      trial: trialWorkflow,
      subscription: subscriptionWorkflow,
    },
    config: {
      workerId: process.env.WORKER_ID || 'worker-1',
      pollInterval: '5s',
      lockTtl: '30s',
      maxConcurrency: 20,
      enableListen: true,
    },
    handlers,
  })

  console.log('Worker started and listening for workflows')

  // 6. Graceful shutdown
  process.on('SIGTERM', async () => {
    console.log('Shutting down worker...')
    await worker.stop()
    await db.close()
    process.exit(0)
  })
}

startWorker().catch((err) => {
  console.error('Worker startup failed:', err)
  process.exit(1)
})
```

### Manual Workflow Processing

```typescript
import { processWorkflow } from '@eventflow/worker'
import { createPostgresStore } from '@eventflow/postgres'

const store = createPostgresStore(db)

const workflowRegistry = {
  order: orderWorkflow,
}

// Process specific workflow (useful for retries or debugging)
const result = await processWorkflow(
  'order-123',
  store,
  workflowRegistry,
  effectHandlers
)

if (result.success) {
  console.log(`✓ Processed ${result.effectsExecuted} effects`)
} else {
  console.error('✗ Processing failed:', result.error?.message)
  // Move to dead letter queue or retry
}
```

### Multi-Tenant Worker

```typescript
import { createWorker } from '@eventflow/worker'

const worker = await createWorker({
  store,
  workflows: {
    order: orderWorkflow,
  },
  config: {
    workerId: 'worker-tenant-1',
    // Worker will only process workflows for this tenant
    tenantId: 'acme-corp',
  },
})
```

### Duration Parsing

```typescript
import { parseDuration } from '@eventflow/worker'

const config = {
  pollInterval: parseDuration('5s'),
  lockTtl: parseDuration('30s'),
  retryBackoff: parseDuration('2s'),
}

console.log(config)
// { pollInterval: 5000, lockTtl: 30000, retryBackoff: 2000 }
```

## TypeScript Support

All types are fully exported:

```typescript
import type {
  Worker,
  CreateWorkerOptions,
  WorkflowRegistry,
  WorkerConfig,
  ProcessResult,
} from '@eventflow/worker'
```

---

**Part of [EventFlow](../../README.md)** — Event-sourced workflow orchestration on PostgreSQL
