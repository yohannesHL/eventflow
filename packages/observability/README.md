# @eventflow/observability

> Timeline, debug dumps, dry replay, and metrics for EventFlow workflows

## Installation

```bash
pnpm add @eventflow/observability
```

## Overview

`@eventflow/observability` provides tools for inspecting, debugging, and monitoring workflows. It includes timeline visualization, debug dumps, dry replay (what-if analysis), and metric constants for instrumentation.

## Key Concepts

### Observer

A high-level API for inspecting workflow state and history.

### Timeline

A chronological view of events and state transitions.

### Debug Dump

A comprehensive snapshot of workflow state, events, metadata, and configuration for troubleshooting.

### Dry Replay

Replay events without side effects to test what would happen with different inputs or logic.

### Metrics

Constants for standardized metric names (duration, event count, error rates, etc).

## API Reference

### `createObserver(store, workflow)`

Create an observer for a workflow.

```typescript
import { createObserver } from '@eventflow/observability'
import { createPostgresStore } from '@eventflow/postgres'
import { orderWorkflow } from './workflows'

const store = createPostgresStore(db)
const observer = createObserver(store, orderWorkflow)

// Get timeline
const timeline = await observer.getTimeline('order-123')

// Get debug dump
const dump = await observer.debug('order-123')

// Dry replay
const dryReplayResult = await observer.dryReplay('order-123', [
  { type: 'PAYMENT_FAILED', payload: { reason: 'Insufficient funds' } },
])
```

**Parameters:**
- `store` (PostgresStore): Event store
- `workflow` (WorkflowDefinition): Workflow definition

**Returns:** `Observer` with methods:
- `getTimeline(workflowId)` — Get event timeline
- `debug(workflowId)` — Get debug dump
- `dryReplay(workflowId, additionalEvents)` — Dry replay with new events

### `getTimeline(store, workflowId)`

Get a timeline of events and state transitions.

```typescript
import { getTimeline } from '@eventflow/observability'

const timeline = await getTimeline(store, 'order-123')

timeline.forEach((entry) => {
  console.log(`[${entry.sequence}] ${entry.timestamp.toISOString()}`)
  console.log(`  Event: ${entry.event.type}`)
  console.log(`  State: ${JSON.stringify(entry.state)}`)
  console.log(`  Effects: ${entry.effects.length}`)
})
```

**Parameters:**
- `store` (PostgresStore): Event store
- `workflowId` (string): Workflow ID

**Returns:** `Promise<TimelineEntry[]>` — Array of timeline entries with:
  - `sequence` (number): Event sequence number
  - `timestamp` (Date): Event timestamp
  - `event` (EventEnvelope): The event
  - `state` (T): State after event
  - `effects` (Effect[]): Effects produced by reactors

### `debug(store, workflow, workflowId)`

Generate a comprehensive debug dump.

```typescript
import { debug } from '@eventflow/observability'

const dump = await debug(store, orderWorkflow, 'order-123')

console.log('Workflow:', dump.workflowName, 'v' + dump.workflowVersion)
console.log('Status:', dump.status)
console.log('Current state:', dump.state)
console.log('Total events:', dump.eventCount)
console.log('Last event:', dump.lastEvent?.type)
console.log('Timeline:', dump.timeline)
console.log('Metadata:', dump.metadata)
```

**Parameters:**
- `store` (PostgresStore): Event store
- `workflow` (WorkflowDefinition<T>): Workflow definition
- `workflowId` (string): Workflow ID

**Returns:** `Promise<DebugDump<T>>` with:
  - `workflowId` (string)
  - `workflowName` (string)
  - `workflowVersion` (number)
  - `status` (string)
  - `state` (T): Current state
  - `eventCount` (number)
  - `lastEvent` (EventEnvelope | null)
  - `timeline` (TimelineEntry[])
  - `metadata` (object): Tenant ID, created/updated timestamps

### `dryReplay(store, workflow, workflowId, additionalEvents)`

Replay workflow with hypothetical events (no side effects).

```typescript
import { dryReplay } from '@eventflow/observability'

// What if payment fails?
const result = await dryReplay(
  store,
  orderWorkflow,
  'order-123',
  [{ type: 'PAYMENT_FAILED', payload: { reason: 'Card declined' } }]
)

console.log('Final state:', result.state)
console.log('Effects:', result.effects)
console.log('Would emit:', result.effects.filter((e) => e.kind === 'emit'))
```

**Parameters:**
- `store` (PostgresStore): Event store
- `workflow` (WorkflowDefinition<T>): Workflow definition
- `workflowId` (string): Workflow ID
- `additionalEvents` (EventEnvelope[]): Hypothetical events to append

**Returns:** `Promise<DryReplayResult<T>>` with:
  - `state` (T): Final state after replay
  - `effects` (Effect[]): All effects produced
  - `eventCount` (number): Total events replayed

### `METRICS`

Constants for metric names (for instrumentation with Prometheus, StatsD, etc).

```typescript
import { METRICS } from '@eventflow/observability'

// Example with Prometheus client
const prometheusClient = require('prom-client')

const workflowDuration = new prometheusClient.Histogram({
  name: METRICS.WORKFLOW_DURATION,
  help: 'Workflow execution duration',
  labelNames: ['workflow_name', 'status'],
})

const eventCounter = new prometheusClient.Counter({
  name: METRICS.EVENTS_PROCESSED,
  help: 'Total events processed',
  labelNames: ['workflow_name', 'event_type'],
})

const errorCounter = new prometheusClient.Counter({
  name: METRICS.REACTOR_ERRORS,
  help: 'Reactor errors',
  labelNames: ['workflow_name', 'reactor_name'],
})
```

**Available Metrics:**
- `WORKFLOW_DURATION` — Workflow execution time
- `EVENTS_PROCESSED` — Event count
- `REACTOR_ERRORS` — Reactor error count
- `EFFECTS_EXECUTED` — Effect execution count
- `REPLAY_DURATION` — Replay time
- `STORE_LATENCY` — Store operation latency

## Usage Example

### Timeline Visualization

```typescript
import { getTimeline } from '@eventflow/observability'
import { createPostgresStore } from '@eventflow/postgres'

const store = createPostgresStore(db)

async function showWorkflowTimeline(workflowId: string) {
  const timeline = await getTimeline(store, workflowId)

  console.log(`\nTimeline for ${workflowId}:\n`)
  
  timeline.forEach((entry) => {
    const time = entry.timestamp.toISOString().slice(11, 19) // HH:MM:SS
    console.log(`[${entry.sequence}] ${time} - ${entry.event.type}`)
    console.log(`    State: ${JSON.stringify(entry.state)}`)
    
    if (entry.effects.length > 0) {
      console.log(`    Effects:`)
      entry.effects.forEach((effect) => {
        console.log(`      - ${effect.kind}`)
      })
    }
    console.log()
  })
}

await showWorkflowTimeline('order-123')
```

### Debug Dump

```typescript
import { debug } from '@eventflow/observability'

async function debugWorkflow(workflowId: string) {
  const dump = await debug(store, orderWorkflow, workflowId)

  console.log('=== DEBUG DUMP ===')
  console.log(`Workflow: ${dump.workflowName} v${dump.workflowVersion}`)
  console.log(`ID: ${dump.workflowId}`)
  console.log(`Status: ${dump.status}`)
  console.log(`Tenant: ${dump.metadata.tenantId}`)
  console.log(`Created: ${dump.metadata.createdAt}`)
  console.log(`Updated: ${dump.metadata.updatedAt}`)
  console.log(`\nCurrent State:`)
  console.log(JSON.stringify(dump.state, null, 2))
  console.log(`\nEvent Count: ${dump.eventCount}`)
  
  if (dump.lastEvent) {
    console.log(`Last Event: ${dump.lastEvent.type}`)
    console.log(`  Payload: ${JSON.stringify(dump.lastEvent.payload)}`)
  }

  console.log(`\nTimeline (${dump.timeline.length} entries):`)
  dump.timeline.slice(-5).forEach((entry) => {
    console.log(`  [${entry.sequence}] ${entry.event.type}`)
  })
}

await debugWorkflow('order-123')
```

### Dry Replay (What-If Analysis)

```typescript
import { dryReplay } from '@eventflow/observability'

async function testPaymentFailure(workflowId: string) {
  console.log('Testing: What if payment fails?')

  const result = await dryReplay(
    store,
    orderWorkflow,
    workflowId,
    [
      { 
        type: 'PAYMENT_FAILED', 
        payload: { reason: 'Insufficient funds' },
        metadata: { eventId: 'test-1', timestamp: new Date() }
      },
    ]
  )

  console.log('Final state:', result.state)
  console.log('Total events:', result.eventCount)
  console.log('Effects produced:')
  
  result.effects.forEach((effect) => {
    if (effect.kind === 'emit') {
      console.log(`  - Emit: ${effect.eventType}`)
    } else if (effect.kind === 'log') {
      console.log(`  - Log: [${effect.level}] ${effect.message}`)
    }
  })
}

await testPaymentFailure('order-123')
```

### Observer API

```typescript
import { createObserver } from '@eventflow/observability'

const observer = createObserver(store, orderWorkflow)

// Timeline
const timeline = await observer.getTimeline('order-123')
console.log(`Timeline has ${timeline.length} entries`)

// Debug
const dump = await observer.debug('order-123')
console.log(`Current status: ${dump.status}`)

// Dry replay
const whatIf = await observer.dryReplay('order-123', [
  { type: 'ORDER_CANCELLED', payload: { reason: 'Customer request' } },
])
console.log(`After cancellation, state would be:`, whatIf.state)
```

### Metrics Integration

```typescript
import { METRICS } from '@eventflow/observability'
import StatsD from 'node-statsd'

const statsd = new StatsD({ host: 'localhost', port: 8125 })

// Track workflow duration
const startTime = Date.now()
await processWorkflow('order-123')
const duration = Date.now() - startTime

statsd.timing(METRICS.WORKFLOW_DURATION, duration, ['workflow:order'])

// Count events
statsd.increment(METRICS.EVENTS_PROCESSED, 1, ['workflow:order', 'event:ORDER_PLACED'])

// Track errors
try {
  await executeReactor(reactor, event, state)
} catch (err) {
  statsd.increment(METRICS.REACTOR_ERRORS, 1, ['workflow:order', 'reactor:onOrderPlaced'])
  throw err
}
```

### Custom Metrics

```typescript
import { METRICS } from '@eventflow/observability'

// Use standard metric names for consistency
const metrics = {
  workflowDuration: `${METRICS.WORKFLOW_DURATION}_ms`,
  eventsProcessed: `${METRICS.EVENTS_PROCESSED}_total`,
  reactorErrors: `${METRICS.REACTOR_ERRORS}_total`,
  effectsExecuted: `${METRICS.EFFECTS_EXECUTED}_total`,
  replayDuration: `${METRICS.REPLAY_DURATION}_ms`,
  storeLatency: `${METRICS.STORE_LATENCY}_ms`,
}

// Export for monitoring dashboards
console.log('Metric names:', metrics)
```

## TypeScript Support

All types are fully exported:

```typescript
import type {
  Observer,
  TimelineEntry,
  DebugDump,
  DryReplayResult,
} from '@eventflow/observability'
```

---

**Part of [EventFlow](../../README.md)** — Event-sourced workflow orchestration on PostgreSQL
