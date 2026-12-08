# @eventflow/scheduler

> Timer and cron management for scheduled events in EventFlow

## Installation

```bash
pnpm add @eventflow/scheduler
```

## Overview

`@eventflow/scheduler` handles time-based event scheduling with support for one-time timers and recurring cron expressions. It integrates with the event store to persist scheduled events and fires them at the right time.

## Key Concepts

### Scheduler

A daemon that polls for pending scheduled events and dispatches them when due.

### Timers

One-time events scheduled for a specific timestamp.

### Cron

Recurring events defined by cron expressions (e.g., `0 0 * * *` for daily at midnight).

### Persistence

All scheduled events are stored in the database, surviving restarts and crashes.

## API Reference

### `createScheduler(store, config?)`

Create and start a scheduler daemon.

```typescript
import { createScheduler } from '@eventflow/scheduler'
import { createPostgresStore } from '@eventflow/postgres'

const store = createPostgresStore(db)

const scheduler = await createScheduler(store, {
  pollInterval: 5000, // Check every 5 seconds
  maxBatchSize: 100,
  timezone: 'UTC',
})

// Scheduler is now running

// Graceful shutdown
process.on('SIGTERM', async () => {
  await scheduler.stop()
})
```

**Parameters:**
- `store` (PostgresStore): Event store
- `config?` (SchedulerConfig):
  - `pollInterval` (number): Milliseconds between checks (default: 5000)
  - `maxBatchSize` (number): Max events per poll (default: 100)
  - `timezone` (string): Timezone for cron (default: 'UTC')

**Returns:** `Promise<Scheduler>` with `stop()` method

### `firePendingTimers(store)`

Manually fire all pending scheduled events (useful for testing).

```typescript
import { firePendingTimers } from '@eventflow/scheduler'

const firedCount = await firePendingTimers(store)
console.log(`Fired ${firedCount} pending events`)
```

**Parameters:**
- `store` (PostgresStore): Event store

**Returns:** `Promise<number>` — Count of events fired

### `parseCron(expression)`

Parse a cron expression into structured fields.

```typescript
import { parseCron } from '@eventflow/scheduler'

const cron = parseCron('0 0 * * *')
console.log(cron)
// {
//   minute: '0',
//   hour: '0',
//   dayOfMonth: '*',
//   month: '*',
//   dayOfWeek: '*',
// }

const invalid = parseCron('invalid')
// Throws error
```

**Parameters:**
- `expression` (string): Cron expression (5-field format)

**Returns:** `CronFields` object

**Throws:** Error if expression is invalid

### `getNextRun(cronExpression, from?)`

Calculate the next run time for a cron expression.

```typescript
import { getNextRun } from '@eventflow/scheduler'

// Daily at midnight
const next = getNextRun('0 0 * * *')
console.log(next) // Next midnight

// Every 15 minutes
const next15 = getNextRun('*/15 * * * *')
console.log(next15) // Next 15-minute mark

// From specific time
const nextFrom = getNextRun('0 0 * * *', new Date('2024-01-15T12:00:00Z'))
console.log(nextFrom) // 2024-01-16T00:00:00Z
```

**Parameters:**
- `cronExpression` (string): Cron expression
- `from?` (Date): Starting point (default: now)

**Returns:** `Date` — Next scheduled run time

## Usage Example

### One-Time Timer

```typescript
import { createPostgresStore } from '@eventflow/postgres'
import { createScheduler } from '@eventflow/scheduler'

const store = createPostgresStore(db)
const scheduler = await createScheduler(store)

// Schedule event for 1 hour from now
await store.scheduleEvent(
  'trial-123',
  { type: 'TRIAL_REMINDER', payload: { message: 'Trial ending soon' } },
  new Date(Date.now() + 3600000) // 1 hour
)

// Scheduler will fire the event automatically at the scheduled time
```

### Recurring Cron Job

```typescript
import { createScheduler, getNextRun } from '@eventflow/scheduler'

const store = createPostgresStore(db)
const scheduler = await createScheduler(store, {
  pollInterval: 10000, // Check every 10 seconds
  timezone: 'America/New_York',
})

// Schedule daily report at 9 AM
const cronExpression = '0 9 * * *'

async function scheduleNextReport() {
  const nextRun = getNextRun(cronExpression)
  
  await store.scheduleEvent(
    'reports-workflow',
    { type: 'GENERATE_DAILY_REPORT', payload: {} },
    nextRun
  )
  
  console.log(`Next report scheduled for ${nextRun}`)
}

// Initial schedule
await scheduleNextReport()

// After report fires, reschedule the next one
// (This would be handled by a reactor in practice)
```

### Manual Timer Execution

```typescript
import { firePendingTimers } from '@eventflow/scheduler'

// Useful for testing or manual processing
const firedCount = await firePendingTimers(store)
console.log(`Manually fired ${firedCount} events`)
```

### Cron Parsing and Validation

```typescript
import { parseCron, getNextRun } from '@eventflow/scheduler'

const expressions = [
  '0 0 * * *',       // Daily at midnight
  '*/5 * * * *',     // Every 5 minutes
  '0 9-17 * * 1-5',  // Weekdays 9 AM - 5 PM
  '0 0 1 * *',       // First of the month
]

for (const expr of expressions) {
  try {
    const fields = parseCron(expr)
    const next = getNextRun(expr)
    console.log(`${expr} → next run: ${next}`)
  } catch (err) {
    console.error(`Invalid cron: ${expr}`, err.message)
  }
}
```

### Timezone-Aware Scheduling

```typescript
import { createScheduler, getNextRun } from '@eventflow/scheduler'

const scheduler = await createScheduler(store, {
  timezone: 'America/Los_Angeles',
})

// "9 AM PT" resolves to different UTC times throughout the year
const next = getNextRun('0 9 * * *')
console.log('9 AM PT in UTC:', next.toISOString())
```

### Integration with Workflow

```typescript
import { createWorkflow, schedule, emit } from '@eventflow/core'
import { createScheduler } from '@eventflow/scheduler'

const trialWorkflow = createWorkflow({
  name: 'trial',
  version: 1,
  initialState: { status: 'active', expiresAt: null },
  reducer: (state, event) => {
    switch (event.type) {
      case 'TRIAL_STARTED':
        return { ...state, expiresAt: event.payload.expiresAt }
      case 'TRIAL_EXPIRED':
        return { ...state, status: 'expired' }
      default:
        return state
    }
  },
  reactors: {
    TRIAL_STARTED: (event, state) => [
      schedule(
        { type: 'TRIAL_EXPIRED', payload: {} },
        state.expiresAt
      ),
      emit('REMINDER_SCHEDULED', {}),
    ],
  },
})

// Scheduler automatically picks up scheduled events from reactors
const scheduler = await createScheduler(store)
```

### Testing Scheduled Events

```typescript
import { createInMemoryStore, timeTravel } from '@eventflow/testing'
import { firePendingTimers } from '@eventflow/scheduler'

describe('Scheduled Events', () => {
  it('should fire reminder after 24 hours', async () => {
    const store = createInMemoryStore()

    await store.scheduleEvent(
      'trial-123',
      { type: 'TRIAL_REMINDER', payload: {} },
      new Date(Date.now() + 86400000)
    )

    // Option 1: Time travel (in-memory only)
    const result = await timeTravel(store, 'trial-123', new Date(Date.now() + 86400000))
    expect(result.firedEvents).toHaveLength(1)

    // Option 2: Fire pending (works with real store too)
    const fired = await firePendingTimers(store)
    expect(fired).toBe(1)
  })
})
```

## Cron Expression Format

EventFlow uses standard 5-field cron expressions:

```
┌───────────── minute (0 - 59)
│ ┌───────────── hour (0 - 23)
│ │ ┌───────────── day of month (1 - 31)
│ │ │ ┌───────────── month (1 - 12)
│ │ │ │ ┌───────────── day of week (0 - 6) (Sunday to Saturday)
│ │ │ │ │
│ │ │ │ │
* * * * *
```

**Examples:**
- `0 0 * * *` — Daily at midnight
- `*/15 * * * *` — Every 15 minutes
- `0 9-17 * * 1-5` — Weekdays 9 AM to 5 PM (hourly)
- `0 0 1 * *` — First day of every month at midnight
- `0 0 * * 0` — Every Sunday at midnight

## TypeScript Support

All types are fully exported:

```typescript
import type {
  Scheduler,
  SchedulerConfig,
  CronFields,
} from '@eventflow/scheduler'
```

---

**Part of [EventFlow](../../README.md)** — Event-sourced workflow orchestration on PostgreSQL
