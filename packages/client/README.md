# @eventflow/client

> Developer API for dispatching actions, querying state, and managing workflows

## Installation

```bash
pnpm add @eventflow/client
```

## Overview

`@eventflow/client` provides a high-level facade for interacting with EventFlow workflows. It wraps the store and runtime to offer simple methods for dispatching actions, querying state and events, sending signals, and subscribing to real-time updates.

## Key Concepts

### Client Facade

A unified API that abstracts away store operations and event handling.

### Dispatch

Send actions to workflows, triggering event emission and state transitions.

### Query

Read current state, event history, and workflow metadata.

### Signal

Send external signals to paused workflows (approvals, webhooks, manual triggers).

### Subscribe

Listen to workflow events in real-time via PostgreSQL LISTEN/NOTIFY.

## API Reference

### `createClient(workflow, store)`

Create a client for a specific workflow.

```typescript
import { createClient } from '@eventflow/client'
import { createPostgresStore } from '@eventflow/postgres'
import { orderWorkflow } from './workflows'

const store = createPostgresStore(db)
const client = createClient(orderWorkflow, store)

// Dispatch action
await client.dispatch('order-123', 'PLACE_ORDER', {
  items: ['SKU-A', 'SKU-B'],
  total: 99.99,
})

// Query state
const state = await client.getState('order-123')
console.log(state.status) // 'paid'

// Send signal
await client.sendSignal('order-123', 'APPROVE_SHIPMENT', {})

// Subscribe to events
const subscription = await client.subscribe('order-123', (event) => {
  console.log('Event received:', event.type)
})
```

**Parameters:**
- `workflow` (WorkflowDefinition<T>): Workflow definition
- `store` (PostgresStore): Event store

**Returns:** `EventFlowClient<T>` with methods:
- `dispatch(workflowId, actionType, payload, options?)` — Dispatch action
- `getState(workflowId)` — Get current state
- `getEvents(workflowId, options?)` — Get event history
- `sendSignal(workflowId, signalId, payload?)` — Send signal
- `pauseWorkflow(workflowId)` — Pause workflow
- `resumeWorkflow(workflowId)` — Resume workflow
- `cancelWorkflow(workflowId)` — Cancel workflow
- `replay(workflowId)` — Replay workflow history
- `subscribe(workflowId, handler)` — Subscribe to events

### `dispatchAction(store, workflow, workflowId, actionType, payload, options?)`

Dispatch an action to a workflow (low-level API).

```typescript
import { dispatchAction } from '@eventflow/client'

await dispatchAction(
  store,
  orderWorkflow,
  'order-123',
  'PLACE_ORDER',
  { items: ['SKU-A'], total: 49.99 },
  { idempotencyKey: 'idem-456' }
)
```

**Parameters:**
- `store` (PostgresStore): Event store
- `workflow` (WorkflowDefinition): Workflow definition
- `workflowId` (string): Workflow instance ID
- `actionType` (string): Action type
- `payload` (unknown): Action payload
- `options?` (DispatchOptions): Optional idempotency key, tenant ID

**Returns:** `Promise<void>`

### `getState(store, workflow, workflowId)`

Get current workflow state by replaying events.

```typescript
import { getState } from '@eventflow/client'

const state = await getState(store, orderWorkflow, 'order-123')
console.log(state)
```

**Parameters:**
- `store` (PostgresStore): Event store
- `workflow` (WorkflowDefinition<T>): Workflow definition
- `workflowId` (string): Workflow instance ID

**Returns:** `Promise<T>` — Current state

### `getEvents(store, workflowId)`

Fetch event history for a workflow.

```typescript
import { getEvents } from '@eventflow/client'

const events = await getEvents(store, 'order-123')
events.forEach((event) => {
  console.log(event.type, event.timestamp)
})
```

**Parameters:**
- `store` (PostgresStore): Event store
- `workflowId` (string): Workflow instance ID

**Returns:** `Promise<EventEnvelope[]>` — Array of events

### `sendSignal(store, workflowId, signalId, payload?)`

Send a signal to a workflow waiting for external input.

```typescript
import { sendSignal } from '@eventflow/client'

await sendSignal(store, 'order-123', 'MANAGER_APPROVAL', { approved: true })
```

**Parameters:**
- `store` (PostgresStore): Event store
- `workflowId` (string): Workflow instance ID
- `signalId` (string): Signal identifier
- `payload?` (unknown): Optional signal data

**Returns:** `Promise<void>`

### `pauseWorkflow(store, workflowId)`

Pause a workflow (stops processing until resumed).

```typescript
import { pauseWorkflow } from '@eventflow/client'

await pauseWorkflow(store, 'order-123')
```

**Parameters:**
- `store` (PostgresStore): Event store
- `workflowId` (string): Workflow instance ID

**Returns:** `Promise<void>`

### `resumeWorkflow(store, workflowId)`

Resume a paused workflow.

```typescript
import { resumeWorkflow } from '@eventflow/client'

await resumeWorkflow(store, 'order-123')
```

**Parameters:**
- `store` (PostgresStore): Event store
- `workflowId` (string): Workflow instance ID

**Returns:** `Promise<void>`

### `cancelWorkflow(store, workflowId)`

Cancel a workflow (terminal state).

```typescript
import { cancelWorkflow } from '@eventflow/client'

await cancelWorkflow(store, 'order-123')
```

**Parameters:**
- `store` (PostgresStore): Event store
- `workflowId` (string): Workflow instance ID

**Returns:** `Promise<void>`

### `replayWorkflowHistory(store, workflow, workflowId)`

Replay workflow and return state + event timeline.

```typescript
import { replayWorkflowHistory } from '@eventflow/client'

const history = await replayWorkflowHistory(store, orderWorkflow, 'order-123')

console.log('Timeline:')
history.forEach((entry) => {
  console.log(`${entry.sequence}: ${entry.event.type} → state:`, entry.state)
})
```

**Parameters:**
- `store` (PostgresStore): Event store
- `workflow` (WorkflowDefinition<T>): Workflow definition
- `workflowId` (string): Workflow instance ID

**Returns:** `Promise<ReplayHistoryEntry<T>[]>` — Timeline of events and state

### `subscribeToEvents(store, workflowId, handler)`

Subscribe to real-time events via LISTEN/NOTIFY.

```typescript
import { subscribeToEvents } from '@eventflow/client'

const subscription = await subscribeToEvents(store, 'order-123', (event) => {
  console.log('New event:', event.type, event.payload)
})

// Later: unsubscribe
await subscription.unsubscribe()
```

**Parameters:**
- `store` (PostgresStore): Event store
- `workflowId` (string): Workflow instance ID
- `handler` (EventHandler): Callback for each event

**Returns:** `Promise<Subscription>` with `unsubscribe()` method

## Usage Example

### Complete Client Usage

```typescript
import { createClient } from '@eventflow/client'
import { createDatabase, createPostgresStore } from '@eventflow/postgres'
import { createWorkflow, emit } from '@eventflow/core'

// Define workflow
const orderWorkflow = createWorkflow({
  name: 'order',
  version: 1,
  initialState: { status: 'pending', items: [] },
  reducer: (state, event) => {
    switch (event.type) {
      case 'ORDER_PLACED':
        return { ...state, items: event.payload.items, status: 'placed' }
      case 'ORDER_SHIPPED':
        return { ...state, status: 'shipped' }
      default:
        return state
    }
  },
  reactors: {
    ORDER_PLACED: (event, state) => [emit('ORDER_SHIPPED', {})],
  },
})

// Setup
const db = await createDatabase({ /* config */ })
const store = createPostgresStore(db)
const client = createClient(orderWorkflow, store)

// Create workflow instance
await store.createWorkflow({
  workflowId: 'order-123',
  workflowName: 'order',
  tenantId: 'acme',
  status: 'active',
})

// Dispatch action
await client.dispatch('order-123', 'PLACE_ORDER', {
  items: ['SKU-A', 'SKU-B'],
  total: 99.99,
})

// Query state
const state = await client.getState('order-123')
console.log(state.status) // 'shipped'

// Get events
const events = await client.getEvents('order-123')
console.log(events.map((e) => e.type)) // ['ORDER_PLACED', 'ORDER_SHIPPED']

// Replay history
const timeline = await client.replay('order-123')
timeline.forEach((entry) => {
  console.log(`[${entry.sequence}] ${entry.event.type}`)
})
```

### Real-Time Subscription

```typescript
import { createClient } from '@eventflow/client'

const client = createClient(orderWorkflow, store)

// Subscribe to workflow events
const subscription = await client.subscribe('order-123', (event) => {
  console.log('Event received:', event.type, event.payload)
  
  // Update UI, send notification, etc.
  if (event.type === 'ORDER_SHIPPED') {
    console.log('Order shipped! Send email to customer.')
  }
})

// Cleanup on shutdown
process.on('SIGTERM', async () => {
  await subscription.unsubscribe()
})
```

### Signal-Based Approval Flow

```typescript
import { createClient } from '@eventflow/client'

const client = createClient(orderWorkflow, store)

// Workflow reaches a point where it emits `signal('APPROVAL_REQUIRED')`
// Worker pauses workflow and waits...

// Elsewhere: manager approves
await client.sendSignal('order-123', 'APPROVAL_REQUIRED', { approved: true })

// Workflow resumes and continues processing
```

### Idempotent Dispatch

```typescript
import { dispatchAction } from '@eventflow/client'

await dispatchAction(
  store,
  orderWorkflow,
  'order-123',
  'PLACE_ORDER',
  { items: ['SKU-A'] },
  { 
    idempotencyKey: 'order-123-place-order-2024-01-15',
    tenantId: 'acme',
  }
)

// Retrying with same key won't duplicate the action
await dispatchAction(
  store,
  orderWorkflow,
  'order-123',
  'PLACE_ORDER',
  { items: ['SKU-A'] },
  { idempotencyKey: 'order-123-place-order-2024-01-15' }
)
// No-op: idempotency key already exists
```

## TypeScript Support

All types are fully exported:

```typescript
import type {
  EventFlowClient,
  DispatchOptions,
  ReplayHistoryEntry,
  EventHandler,
  Subscription,
} from '@eventflow/client'
```

---

**Part of [EventFlow](../../README.md)** — Event-sourced workflow orchestration on PostgreSQL
