# @eventflow/testing

> Test harness, in-memory store, and replay verification for EventFlow

## Installation

```bash
pnpm add -D @eventflow/testing
```

## Overview

`@eventflow/testing` provides tools for testing workflows without a real database. It includes an in-memory event store, a given/when/then test harness, replay verification, effect inspection, and time-travel utilities.

## Key Concepts

### Test Harness

A fluent API for testing workflows: `given()` sets up initial state, `when()` applies an event, `then()` asserts state and effects.

### In-Memory Store

A fast, ephemeral event store for tests — no PostgreSQL required.

### Replay Verification

Ensures that replaying the same events produces identical effects (determinism checks).

### Time Travel

Fast-forward time to test scheduled events and timers without waiting.

## API Reference

### `createTestHarness(workflow)`

Create a test harness for a workflow.

```typescript
import { createTestHarness } from '@eventflow/testing'
import { createWorkflow, emit } from '@eventflow/core'

const counterWorkflow = createWorkflow({
  name: 'counter',
  version: 1,
  initialState: { count: 0 },
  reducer: (state, event) => {
    if (event.type === 'INCREMENTED') return { count: state.count + 1 }
    return state
  },
  reactors: {
    INCREMENTED: (event, state) => {
      if (state.count >= 3) return [emit('COMPLETED', {})]
      return []
    },
  },
})

const harness = createTestHarness(counterWorkflow)

// Given: Set up initial state
harness.given(
  { type: 'INCREMENTED', payload: {} },
  { type: 'INCREMENTED', payload: {} }
)

// When: Apply event
const result = await harness.when({ type: 'INCREMENTED', payload: {} })

// Then: Assert
expect(result.state.count).toBe(3)
expect(result.effects).toHaveLength(1)
expect(result.effects[0]).toEqual(emit('COMPLETED', {}))
```

**Methods:**
- `given(...events)` — Set up state from events (chainable)
- `when(event)` — Apply event and return `{ state, effects }`
- `getState()` — Get current state
- `getEvents()` — Get all events
- `reset()` — Clear all events and reset state

**Returns:** `TestHarness<T>`

### `createInMemoryStore()`

Create an in-memory event store.

```typescript
import { createInMemoryStore } from '@eventflow/testing'

const store = createInMemoryStore()

// Use like a real store
await store.createWorkflow({
  workflowId: 'wf-123',
  workflowName: 'test',
  tenantId: 'test-tenant',
  status: 'active',
})

await store.appendEvents('wf-123', [
  { type: 'EVENT_A', payload: { value: 1 } },
  { type: 'EVENT_B', payload: { value: 2 } },
])

const events = await store.getEvents('wf-123')
expect(events).toHaveLength(2)

const workflow = await store.getWorkflow('wf-123')
expect(workflow.status).toBe('active')
```

**Returns:** `InMemoryEventStore` — Implements same interface as `PostgresStore`

### `verifyReplay(workflow, events)`

Verify that replaying events produces deterministic effects.

```typescript
import { verifyReplay } from '@eventflow/testing'

const events = [
  { type: 'STARTED', payload: {} },
  { type: 'ITEM_ADDED', payload: { item: 'A' } },
  { type: 'ITEM_ADDED', payload: { item: 'B' } },
]

// Replays twice and asserts effects match
await verifyReplay(orderWorkflow, events)
// Throws if effects differ between runs
```

**Parameters:**
- `workflow` (WorkflowDefinition): Workflow to test
- `events` (EventEnvelope[]): Events to replay

**Returns:** `Promise<void>` (throws `DeterminismError` on mismatch)

### `getEffects(workflow, events)`

Replay events and extract all effects produced.

```typescript
import { getEffects } from '@eventflow/testing'

const effects = await getEffects(orderWorkflow, [
  { type: 'ORDER_PLACED', payload: { orderId: '123' } },
  { type: 'PAYMENT_RECEIVED', payload: { amount: 99.99 } },
])

console.log(effects)
// [
//   { kind: 'emit', eventType: 'ORDER_SHIPPED', payload: {} },
//   { kind: 'log', level: 'info', message: 'Order shipped' },
// ]
```

**Parameters:**
- `workflow` (WorkflowDefinition): Workflow to test
- `events` (EventEnvelope[]): Events to replay

**Returns:** `Promise<Effect[]>` — All effects produced by reactors

### `timeTravel(store, workflowId, targetTime)`

Fast-forward time to test scheduled events.

```typescript
import { timeTravel } from '@eventflow/testing'

const store = createInMemoryStore()

// Schedule event for future
await store.scheduleEvent(
  'wf-123',
  { type: 'REMINDER_DUE', payload: {} },
  new Date(Date.now() + 86400000) // 24 hours from now
)

// Time travel to trigger scheduled events
const result = await timeTravel(
  store,
  'wf-123',
  new Date(Date.now() + 86400000)
)

console.log(result.firedEvents) // Events that were due
console.log(result.newState) // State after events applied
```

**Parameters:**
- `store` (InMemoryEventStore): In-memory store
- `workflowId` (string): Workflow ID
- `targetTime` (Date): Time to fast-forward to

**Returns:** `Promise<TimeTravelResult>` with `firedEvents`, `newState`

## Usage Example

### Given/When/Then Testing

```typescript
import { describe, it, expect } from 'vitest'
import { createTestHarness } from '@eventflow/testing'
import { createWorkflow, emit } from '@eventflow/core'

const orderWorkflow = createWorkflow({
  name: 'order',
  version: 1,
  initialState: { status: 'pending', items: [] },
  reducer: (state, event) => {
    switch (event.type) {
      case 'ITEM_ADDED':
        return { ...state, items: [...state.items, event.payload.item] }
      case 'COMPLETED':
        return { ...state, status: 'completed' }
      default:
        return state
    }
  },
  reactors: {
    ITEM_ADDED: (event, state) => {
      if (state.items.length >= 3) return [emit('COMPLETED', {})]
      return []
    },
  },
})

describe('Order Workflow', () => {
  it('should complete after 3 items', async () => {
    const harness = createTestHarness(orderWorkflow)

    // Given: 2 items already added
    harness.given(
      { type: 'ITEM_ADDED', payload: { item: 'A' } },
      { type: 'ITEM_ADDED', payload: { item: 'B' } }
    )

    // When: 3rd item added
    const result = await harness.when({ type: 'ITEM_ADDED', payload: { item: 'C' } })

    // Then: Order completes
    expect(result.state.items).toHaveLength(3)
    expect(result.state.status).toBe('completed')
    expect(result.effects).toHaveLength(1)
    expect(result.effects[0]).toEqual(emit('COMPLETED', {}))
  })

  it('should not complete with fewer than 3 items', async () => {
    const harness = createTestHarness(orderWorkflow)
    harness.given({ type: 'ITEM_ADDED', payload: { item: 'A' } })

    const result = await harness.when({ type: 'ITEM_ADDED', payload: { item: 'B' } })

    expect(result.state.items).toHaveLength(2)
    expect(result.state.status).toBe('pending')
    expect(result.effects).toHaveLength(0)
  })
})
```

### In-Memory Store Testing

```typescript
import { createInMemoryStore } from '@eventflow/testing'
import { createClient } from '@eventflow/client'

describe('Order Client', () => {
  it('should dispatch action and update state', async () => {
    const store = createInMemoryStore()
    const client = createClient(orderWorkflow, store)

    await store.createWorkflow({
      workflowId: 'order-123',
      workflowName: 'order',
      tenantId: 'test',
      status: 'active',
    })

    await client.dispatch('order-123', 'PLACE_ORDER', {
      items: ['SKU-A'],
      total: 49.99,
    })

    const state = await client.getState('order-123')
    expect(state.status).toBe('placed')

    const events = await client.getEvents('order-123')
    expect(events).toHaveLength(1)
    expect(events[0].type).toBe('ORDER_PLACED')
  })
})
```

### Replay Verification

```typescript
import { verifyReplay } from '@eventflow/testing'

describe('Order Workflow Determinism', () => {
  it('should produce identical effects on replay', async () => {
    const events = [
      { type: 'ITEM_ADDED', payload: { item: 'A' } },
      { type: 'ITEM_ADDED', payload: { item: 'B' } },
      { type: 'ITEM_ADDED', payload: { item: 'C' } },
    ]

    // Verifies effects are deterministic
    await verifyReplay(orderWorkflow, events)
  })
})
```

### Effect Inspection

```typescript
import { getEffects } from '@eventflow/testing'

describe('Order Effects', () => {
  it('should emit COMPLETED and log message', async () => {
    const effects = await getEffects(orderWorkflow, [
      { type: 'ITEM_ADDED', payload: { item: 'A' } },
      { type: 'ITEM_ADDED', payload: { item: 'B' } },
      { type: 'ITEM_ADDED', payload: { item: 'C' } },
    ])

    expect(effects).toContainEqual(emit('COMPLETED', {}))
    expect(effects).toContainEqual({
      kind: 'log',
      level: 'info',
      message: 'Order completed',
    })
  })
})
```

### Time Travel Testing

```typescript
import { createInMemoryStore, timeTravel } from '@eventflow/testing'

describe('Scheduled Events', () => {
  it('should fire reminder after 24 hours', async () => {
    const store = createInMemoryStore()

    await store.createWorkflow({
      workflowId: 'trial-123',
      workflowName: 'trial',
      tenantId: 'test',
      status: 'active',
    })

    // Schedule reminder
    const futureTime = new Date(Date.now() + 86400000) // 24 hours
    await store.scheduleEvent(
      'trial-123',
      { type: 'TRIAL_EXPIRED', payload: {} },
      futureTime
    )

    // Time travel to trigger event
    const result = await timeTravel(store, 'trial-123', futureTime)

    expect(result.firedEvents).toHaveLength(1)
    expect(result.firedEvents[0].type).toBe('TRIAL_EXPIRED')
    expect(result.newState.status).toBe('expired')
  })
})
```

## TypeScript Support

All types are fully exported:

```typescript
import type {
  TestHarness,
  WhenResult,
  InMemoryEventStore,
  TimeTravelResult,
} from '@eventflow/testing'
```

---

**Part of [EventFlow](../../README.md)** — Event-sourced workflow orchestration on PostgreSQL
