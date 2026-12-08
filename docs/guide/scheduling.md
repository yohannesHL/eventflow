# Scheduling & Cron

Schedule delayed events and cron-based timers with `@eventflow/scheduler`.

## Creating a Scheduler

```ts
import { createScheduler } from '@eventflow/scheduler'
import { createPostgresStore } from '@eventflow/postgres'

const store = createPostgresStore(db)

const scheduler = createScheduler({
  store,
  pollInterval: '10s',
})

await scheduler.start()
console.log('✓ Scheduler started')
```

## Delayed Events

Schedule events to fire after a delay:

```ts
import { schedule } from '@eventflow/core'

const reactors = {
  ORDER_PLACED: () => [
    schedule('PAYMENT_TIMEOUT', { delay: '15m' }),
  ],
}
```

The scheduler daemon:
1. Polls for pending timers
2. Fires timers that are due
3. Emits the scheduled event

## Cron Expressions

Schedule recurring events with cron:

```ts
const reactors = {
  SUBSCRIPTION_STARTED: (event, state) => [
    schedule('MONTHLY_BILLING', { 
      cron: '0 0 1 * *',  // 1st of every month
      payload: { subscriptionId: state.subscriptionId },
    }),
  ],
}
```

### Cron Syntax

```
 ┌─────────── minute (0 - 59)
 │ ┌───────── hour (0 - 23)
 │ │ ┌─────── day of month (1 - 31)
 │ │ │ ┌───── month (1 - 12)
 │ │ │ │ ┌─── day of week (0 - 6) (Sunday = 0)
 │ │ │ │ │
 * * * * *
```

### Examples

```ts
// Every day at 9 AM
schedule('DAILY_REPORT', { cron: '0 9 * * *' })

// Every Monday at midnight
schedule('WEEKLY_SUMMARY', { cron: '0 0 * * 1' })

// 1st of every month
schedule('MONTHLY_INVOICE', { cron: '0 0 1 * *' })

// Every 5 minutes
schedule('HEALTH_CHECK', { cron: '*/5 * * * *' })

// Weekdays at 6 PM
schedule('DAILY_REMINDER', { cron: '0 18 * * 1-5' })
```

## Delay Formats

Supported delay formats:

- `'1s'` — 1 second
- `'30s'` — 30 seconds
- `'5m'` — 5 minutes
- `'2h'` — 2 hours
- `'1d'` — 1 day
- `'1w'` — 1 week

```ts
schedule('SHORT_TIMEOUT', { delay: '30s' })
schedule('MEDIUM_TIMEOUT', { delay: '5m' })
schedule('LONG_TIMEOUT', { delay: '24h' })
schedule('WEEKLY_REMINDER', { delay: '7d' })
```

## Timer Storage

Timers are stored in the `scheduled_events` table:

```sql
CREATE TABLE scheduled_events (
  id UUID PRIMARY KEY,
  workflow_id TEXT NOT NULL,
  tenant_id TEXT NOT NULL,
  event_type TEXT NOT NULL,
  payload JSONB,
  fire_at TIMESTAMP NOT NULL,
  cron TEXT,
  created_at TIMESTAMP NOT NULL,
  fired_at TIMESTAMP
);
```

## Canceling Timers

Cancel scheduled events:

```ts
import { scheduledQueries } from '@eventflow/postgres'

// Cancel specific timer
await scheduledQueries.cancelScheduledEvent(db, timerId)

// Cancel all timers for a workflow
await scheduledQueries.cancelScheduledEventsByWorkflow(db, workflowId)
```

## Handling Timeouts

Example: Wait for signal with timeout:

```ts
const reactors = {
  VALIDATION_COMPLETED: () => [
    emit('HUMAN_REVIEW_REQUESTED', {}),
    signal.wait('HUMAN_APPROVED', { timeout: '24h' }),
  ],
  
  'signal:HUMAN_APPROVED': () => [
    emit('APPROVED', {}),
  ],
  
  // Handle timeout
  'signal:timeout:HUMAN_APPROVED': () => [
    emit('TIMEOUT_EXPIRED', { reason: 'No response within 24h' }),
    emit('AUTO_REJECTED', {}),
  ],
}
```

## Recurring Workflows

Start a workflow on a schedule:

```ts
// In an initial setup workflow
const setupReactors = {
  SYSTEM_INITIALIZED: () => [
    schedule('DAILY_BACKUP_TRIGGER', { 
      cron: '0 2 * * *',  // 2 AM daily
    }),
  ],
}

// Backup workflow
const backupWorkflow = createWorkflow({
  name: 'backup',
  version: 1,
  initialState: { status: 'pending' },
  reducer: (state, event) => {
    if (event.type === 'DAILY_BACKUP_TRIGGER') {
      return { ...state, status: 'running', startedAt: event.timestamp }
    }
    return state
  },
  reactors: {
    DAILY_BACKUP_TRIGGER: async () => {
      await runBackup()
      return [emit('BACKUP_COMPLETED', {})]
    },
  },
})
```

## Configuration

```ts
interface SchedulerConfig {
  store: PostgresStore
  pollInterval?: string       // Default: '10s'
  batchSize?: number          // Default: 100
  logger?: Logger
}
```

## Graceful Shutdown

```ts
const scheduler = createScheduler({ store, pollInterval: '10s' })
await scheduler.start()

process.on('SIGINT', async () => {
  await scheduler.stop()
  process.exit(0)
})
```

## Best Practices

1. **Set reasonable timeouts** — Don't wait indefinitely
2. **Handle timeout events** — Always react to `signal:timeout:*`
3. **Use cron for recurring** — Better than scheduling in a loop
4. **Monitor scheduler lag** — Alert if timers fire late
5. **Cancel unused timers** — Clean up when workflow completes

## Next Steps

- [Testing](/guide/testing) — Test workflows with timers
- [Workers](/guide/workers) — How workers and schedulers coordinate
- [Deployment](/guide/deployment) — Deploy scheduler daemons
