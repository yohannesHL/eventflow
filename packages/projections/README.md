# @eventflow/projections

> CQRS read models with checkpoints and rebuild capabilities for EventFlow

## Installation

```bash
pnpm add @eventflow/projections
```

## Overview

`@eventflow/projections` enables building read models (projections) from the event stream. Projections transform events into optimized query models, track their position with checkpoints, and support full rebuilds.

## Key Concepts

### Projection

A read model built by processing events sequentially. Unlike workflow state, projections are optimized for queries (e.g., aggregations, joins, denormalized views).

### Projector Function

A pure function `(event, currentModel) => updatedModel` that updates the projection when an event occurs.

### Checkpoint

A marker tracking the last processed event. Enables resume after crashes and idempotent processing.

### Rebuild

Deleting the projection and reprocessing all events from scratch (useful for schema changes).

## API Reference

### `createProjection(options)`

Define a projection.

```typescript
import { createProjection } from '@eventflow/projections'

interface UserCountProjection {
  totalUsers: number
  activeUsers: number
}

const userCountProjection = createProjection<UserCountProjection>({
  name: 'user-count',
  initialState: { totalUsers: 0, activeUsers: 0 },
  projectors: {
    USER_REGISTERED: (event, state) => ({
      ...state,
      totalUsers: state.totalUsers + 1,
      activeUsers: state.activeUsers + 1,
    }),
    USER_DEACTIVATED: (event, state) => ({
      ...state,
      activeUsers: state.activeUsers - 1,
    }),
  },
})
```

**Parameters:**
- `options` (CreateProjectionOptions<T>):
  - `name` (string): Unique projection name
  - `initialState` (T): Starting state
  - `projectors` (Record<string, ProjectorFn<T>>): Event handlers

**Returns:** `ProjectionDefinition<T>`

### `applyEvent(projection, state, event)`

Apply a single event to update projection state.

```typescript
import { applyEvent } from '@eventflow/projections'

const currentState = { totalUsers: 10, activeUsers: 8 }

const newState = applyEvent(
  userCountProjection,
  currentState,
  { type: 'USER_REGISTERED', payload: { userId: '123' } }
)

console.log(newState) // { totalUsers: 11, activeUsers: 9 }
```

**Parameters:**
- `projection` (ProjectionDefinition<T>): Projection definition
- `state` (T): Current state
- `event` (EventEnvelope): Event to apply

**Returns:** `T` — Updated state

### `createProjectionRunner(projection, store, config?)`

Create and start a projection runner daemon.

```typescript
import { createProjectionRunner } from '@eventflow/projections'
import { createPostgresStore } from '@eventflow/postgres'

const store = createPostgresStore(db)

const runner = await createProjectionRunner(
  userCountProjection,
  store,
  {
    pollInterval: 1000,  // Check for new events every 1 second
    batchSize: 100,      // Process up to 100 events per batch
  }
)

// Runner is now processing events

// Stop runner
await runner.stop()
```

**Parameters:**
- `projection` (ProjectionDefinition<T>): Projection definition
- `store` (PostgresStore): Event store
- `config?` (ProjectionRunnerConfig):
  - `pollInterval` (number): Milliseconds between polls (default: 1000)
  - `batchSize` (number): Max events per batch (default: 100)

**Returns:** `Promise<ProjectionRunner>` with `stop()` and `getState()` methods

### `loadCheckpoint(store, projectionName)`

Load the last checkpoint for a projection.

```typescript
import { loadCheckpoint } from '@eventflow/projections'

const checkpoint = await loadCheckpoint(store, 'user-count')

if (checkpoint) {
  console.log(`Last processed event: ${checkpoint.sequenceNumber}`)
  console.log(`State:`, checkpoint.state)
} else {
  console.log('No checkpoint found — starting from beginning')
}
```

**Parameters:**
- `store` (PostgresStore): Event store
- `projectionName` (string): Projection name

**Returns:** `Promise<{ sequenceNumber: number; state: T } | null>`

### `saveCheckpoint(store, projectionName, sequenceNumber, state)`

Save a checkpoint.

```typescript
import { saveCheckpoint } from '@eventflow/projections'

await saveCheckpoint(
  store,
  'user-count',
  1234,
  { totalUsers: 100, activeUsers: 85 }
)
```

**Parameters:**
- `store` (PostgresStore): Event store
- `projectionName` (string): Projection name
- `sequenceNumber` (number): Last processed event sequence
- `state` (T): Current projection state

**Returns:** `Promise<void>`

### `resetCheckpoint(store, projectionName)`

Delete checkpoint (forces full rebuild on next run).

```typescript
import { resetCheckpoint } from '@eventflow/projections'

await resetCheckpoint(store, 'user-count')
console.log('Checkpoint deleted — projection will rebuild from scratch')
```

**Parameters:**
- `store` (PostgresStore): Event store
- `projectionName` (string): Projection name

**Returns:** `Promise<void>`

### `rebuildProjection(projection, store)`

Rebuild a projection from scratch by replaying all events.

```typescript
import { rebuildProjection } from '@eventflow/projections'

console.log('Rebuilding user-count projection...')

const finalState = await rebuildProjection(userCountProjection, store)

console.log('Rebuild complete:', finalState)
```

**Parameters:**
- `projection` (ProjectionDefinition<T>): Projection definition
- `store` (PostgresStore): Event store

**Returns:** `Promise<T>` — Final projection state

## Usage Example

### Basic Projection

```typescript
import { createProjection, createProjectionRunner } from '@eventflow/projections'
import { createPostgresStore } from '@eventflow/postgres'

// Define projection
interface OrderStatsProjection {
  totalOrders: number
  totalRevenue: number
  averageOrderValue: number
}

const orderStatsProjection = createProjection<OrderStatsProjection>({
  name: 'order-stats',
  initialState: { totalOrders: 0, totalRevenue: 0, averageOrderValue: 0 },
  projectors: {
    ORDER_PLACED: (event, state) => {
      const newTotal = state.totalOrders + 1
      const newRevenue = state.totalRevenue + event.payload.amount
      return {
        totalOrders: newTotal,
        totalRevenue: newRevenue,
        averageOrderValue: newRevenue / newTotal,
      }
    },
    ORDER_REFUNDED: (event, state) => {
      const newRevenue = state.totalRevenue - event.payload.amount
      return {
        ...state,
        totalRevenue: newRevenue,
        averageOrderValue: newRevenue / state.totalOrders,
      }
    },
  },
})

// Run projection
const store = createPostgresStore(db)
const runner = await createProjectionRunner(orderStatsProjection, store)

// Query projection state
const stats = await runner.getState()
console.log(`Total orders: ${stats.totalOrders}`)
console.log(`Revenue: $${stats.totalRevenue}`)
console.log(`Avg order value: $${stats.averageOrderValue.toFixed(2)}`)
```

### Rebuilding Projection

```typescript
import { rebuildProjection, resetCheckpoint } from '@eventflow/projections'

async function migrateProjection() {
  // 1. Stop runner
  await runner.stop()

  // 2. Reset checkpoint
  await resetCheckpoint(store, 'order-stats')

  // 3. Rebuild from scratch
  const finalState = await rebuildProjection(orderStatsProjection, store)

  console.log('Projection rebuilt:', finalState)

  // 4. Restart runner
  const newRunner = await createProjectionRunner(orderStatsProjection, store)
}
```

### Manual Event Processing

```typescript
import { applyEvent, loadCheckpoint, saveCheckpoint } from '@eventflow/projections'

async function processEventBatch(events: EventEnvelope[]) {
  // Load checkpoint
  const checkpoint = await loadCheckpoint(store, 'order-stats')
  let state = checkpoint?.state || orderStatsProjection.initialState
  let sequence = checkpoint?.sequenceNumber || 0

  // Process events
  for (const event of events) {
    if (event.sequenceNumber <= sequence) continue // Skip already processed

    state = applyEvent(orderStatsProjection, state, event)
    sequence = event.sequenceNumber
  }

  // Save checkpoint
  await saveCheckpoint(store, 'order-stats', sequence, state)

  return state
}
```

### Multi-Tenant Projection

```typescript
import { createProjection } from '@eventflow/projections'

interface TenantStatsProjection {
  tenantId: string
  userCount: number
  workflowCount: number
}

const tenantStatsProjection = createProjection<Record<string, TenantStatsProjection>>({
  name: 'tenant-stats',
  initialState: {},
  projectors: {
    WORKFLOW_CREATED: (event, state) => {
      const tenantId = event.metadata.tenantId
      const current = state[tenantId] || { tenantId, userCount: 0, workflowCount: 0 }
      
      return {
        ...state,
        [tenantId]: {
          ...current,
          workflowCount: current.workflowCount + 1,
        },
      }
    },
    USER_REGISTERED: (event, state) => {
      const tenantId = event.metadata.tenantId
      const current = state[tenantId] || { tenantId, userCount: 0, workflowCount: 0 }
      
      return {
        ...state,
        [tenantId]: {
          ...current,
          userCount: current.userCount + 1,
        },
      }
    },
  },
})
```

### Denormalized View Projection

```typescript
import { createProjection } from '@eventflow/projections'

interface UserProfileView {
  userId: string
  name: string
  email: string
  orderCount: number
  totalSpent: number
  lastOrderDate: Date | null
}

const userProfileProjection = createProjection<Record<string, UserProfileView>>({
  name: 'user-profiles',
  initialState: {},
  projectors: {
    USER_REGISTERED: (event, state) => ({
      ...state,
      [event.payload.userId]: {
        userId: event.payload.userId,
        name: event.payload.name,
        email: event.payload.email,
        orderCount: 0,
        totalSpent: 0,
        lastOrderDate: null,
      },
    }),
    ORDER_PLACED: (event, state) => {
      const user = state[event.payload.userId]
      if (!user) return state

      return {
        ...state,
        [event.payload.userId]: {
          ...user,
          orderCount: user.orderCount + 1,
          totalSpent: user.totalSpent + event.payload.amount,
          lastOrderDate: new Date(event.metadata.timestamp),
        },
      }
    },
  },
})
```

## TypeScript Support

All types are fully exported:

```typescript
import type {
  ProjectionDefinition,
  ProjectorFn,
  CreateProjectionOptions,
  ProjectionRunner,
  ProjectionRunnerConfig,
} from '@eventflow/projections'
```

---

**Part of [EventFlow](../../README.md)** — Event-sourced workflow orchestration on PostgreSQL
