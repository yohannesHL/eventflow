# Worker Architecture

Workers are daemons that process workflows. They poll for ready workflows, replay events, run reactors, and interpret effects.

## Creating a Worker

```ts
import { createWorker } from '@eventflow/worker'
import { createPostgresStore } from '@eventflow/postgres'
import { myWorkflow } from './workflows.js'

const store = createPostgresStore(db)

const worker = createWorker({
  store,
  workflows: {
    [myWorkflow.name]: myWorkflow,
  },
  concurrency: 5,
  pollInterval: '1s',
  lockTimeout: '30s',
})

await worker.start()
console.log('✓ Worker started')

// Graceful shutdown
process.on('SIGINT', async () => {
  await worker.stop()
  process.exit(0)
})
```

## Configuration

```ts
interface CreateWorkerOptions {
  store: PostgresStore
  workflows: WorkflowRegistry
  concurrency?: number          // Default: 5
  pollInterval?: string         // Default: '1s'
  lockTimeout?: string          // Default: '30s'
  enableNotify?: boolean        // Default: true
  logger?: Logger
}
```

### Concurrency

Number of workflows to process in parallel:

```ts
const worker = createWorker({
  concurrency: 10,  // Process up to 10 workflows concurrently
  // ...
})
```

### Poll Interval

How often to check for ready workflows:

```ts
const worker = createWorker({
  pollInterval: '500ms',  // Check every 500ms
  // ...
})
```

### Lock Timeout

How long to hold a workflow lock:

```ts
const worker = createWorker({
  lockTimeout: '60s',  // Hold lock for 60 seconds
  // ...
})
```

## Workflow Discovery

The worker polls for "ready" workflows — those with:

1. **Status: ready** — Has pending events
2. **Not locked** — Not currently being processed
3. **Not paused** — Not manually paused

Query:

```sql
SELECT * FROM workflows
WHERE status = 'ready'
  AND (locked_until IS NULL OR locked_until < NOW())
  AND NOT paused
ORDER BY updated_at ASC
LIMIT ?
```

## LISTEN/NOTIFY

For low-latency processing, workers use PostgreSQL LISTEN/NOTIFY:

```ts
const worker = createWorker({
  enableNotify: true,  // Default
  // ...
})
```

When an event is appended, Postgres sends a notification:

```sql
NOTIFY eventflow_workflow_ready, '{"workflowId": "...", "tenantId": "..."}';
```

The worker receives the notification and processes the workflow immediately (bypassing the poll interval).

## Locking

Workers acquire an advisory lock before processing:

```sql
UPDATE workflows
SET locked_until = NOW() + INTERVAL '30 seconds',
    locked_by = 'worker-1'
WHERE workflow_id = ?
  AND (locked_until IS NULL OR locked_until < NOW())
RETURNING *;
```

This ensures only one worker processes a workflow at a time.

## Processing Loop

For each ready workflow:

1. **Acquire lock** — Ensure exclusive access
2. **Load events** — Fetch all events since last snapshot
3. **Replay** — Derive current state via reducer
4. **Execute reactors** — Run reactors for new events
5. **Interpret effects** — Handle emit, schedule, log, etc.
6. **Append new events** — Write new events to store
7. **Release lock** — Mark workflow as processed
8. **Repeat** — If new events were added, loop

```
┌──────────────────────────────────────────┐
│ 1. Poll for ready workflows              │
└────────────┬─────────────────────────────┘
             ▼
┌──────────────────────────────────────────┐
│ 2. Acquire lock                          │
└────────────┬─────────────────────────────┘
             ▼
┌──────────────────────────────────────────┐
│ 3. Load events since last snapshot       │
└────────────┬─────────────────────────────┘
             ▼
┌──────────────────────────────────────────┐
│ 4. Replay events → Derive state          │
└────────────┬─────────────────────────────┘
             ▼
┌──────────────────────────────────────────┐
│ 5. Run reactors → Produce effects        │
└────────────┬─────────────────────────────┘
             ▼
┌──────────────────────────────────────────┐
│ 6. Interpret effects → Append events     │
└────────────┬─────────────────────────────┘
             ▼
┌──────────────────────────────────────────┐
│ 7. Release lock                          │
└────────────┬─────────────────────────────┘
             ▼
┌──────────────────────────────────────────┐
│ 8. Loop if new events exist              │
└──────────────────────────────────────────┘
```

## Graceful Shutdown

Workers support graceful shutdown:

```ts
const worker = createWorker({ /* ... */ })
await worker.start()

// Graceful shutdown on SIGINT/SIGTERM
process.on('SIGINT', async () => {
  console.log('Shutting down gracefully...')
  await worker.stop()  // Waits for in-flight workflows
  process.exit(0)
})

process.on('SIGTERM', async () => {
  await worker.stop()
  process.exit(0)
})
```

`worker.stop()`:
1. Stops polling
2. Waits for in-flight workflows to complete
3. Releases locks
4. Closes database connections

## Horizontal Scaling

Run multiple workers for higher throughput:

```
┌─────────────┐   ┌─────────────┐   ┌─────────────┐
│  Worker 1   │   │  Worker 2   │   │  Worker 3   │
│ (5 threads) │   │ (5 threads) │   │ (5 threads) │
└──────┬──────┘   └──────┬──────┘   └──────┬──────┘
       │                 │                 │
       └─────────────────┴─────────────────┘
                         │
                         ▼
               ┌──────────────────┐
               │   PostgreSQL     │
               │   Event Store    │
               └──────────────────┘
```

Each worker:
- Polls independently
- Competes for locks
- Processes different workflows

**No coordination required** — locking ensures safety.

## Monitoring

Track worker metrics:

```ts
import { METRICS } from '@eventflow/observability'

const worker = createWorker({
  // ...
  onWorkflowProcessed: (workflowId, duration) => {
    METRICS.workflow_processed_duration.observe(duration)
  },
  onError: (error, workflowId) => {
    METRICS.workflow_errors.inc()
    console.error('Worker error:', error, workflowId)
  },
})
```

## Dead Letter Queue

Failed workflows (after max retries) are moved to the dead letter queue:

```sql
SELECT * FROM dead_letter_queue
WHERE tenant_id = 'my-tenant'
ORDER BY failed_at DESC;
```

Retry manually:

```ts
import { deadLetterQueries } from '@eventflow/postgres'

const failedWorkflow = await deadLetterQueries.getDeadLetterEntry(db, workflowId)

// Fix the issue, then retry
await deadLetterQueries.retryDeadLetter(db, workflowId)
```

## Environment Variables

Configure via environment:

```env
WORKER_CONCURRENCY=10
WORKER_POLL_INTERVAL=1s
WORKER_LOCK_TIMEOUT=30s
WORKER_ENABLE_NOTIFY=true
```

```ts
import { parseDuration, resolveConfig } from '@eventflow/worker'

const config = resolveConfig({
  concurrency: parseInt(process.env.WORKER_CONCURRENCY || '5'),
  pollInterval: process.env.WORKER_POLL_INTERVAL || '1s',
  lockTimeout: process.env.WORKER_LOCK_TIMEOUT || '30s',
  enableNotify: process.env.WORKER_ENABLE_NOTIFY !== 'false',
})
```

## Best Practices

1. **Use LISTEN/NOTIFY** — Reduces latency vs pure polling
2. **Tune concurrency** — Balance throughput and resource usage
3. **Monitor metrics** — Track processing duration, errors
4. **Graceful shutdown** — Always clean up on SIGINT/SIGTERM
5. **Scale horizontally** — Add workers for higher throughput
6. **Handle dead letters** — Monitor and retry failed workflows
7. **Set appropriate timeouts** — Lock timeout should be > typical workflow duration

## Next Steps

- [Deployment](/guide/deployment) — Production setup
- [Observability](/guide/observability) — Monitoring and debugging
- [Testing](/guide/testing) — Test without workers
