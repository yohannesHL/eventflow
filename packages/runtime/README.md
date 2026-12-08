# @eventflow/runtime

> Event replay engine, reactor execution, and determinism checks for EventFlow

## Installation

```bash
pnpm add @eventflow/runtime
```

## Overview

`@eventflow/runtime` is the execution heart of EventFlow. It replays events to derive state, runs reactors to produce effects, and enforces deterministic behavior to enable reliable replay.

## Key Concepts

### Replay

State is **never** stored directly — it's always derived by replaying all events through the reducer. This guarantees consistency and enables time-travel debugging.

### Reactor Execution

Reactors are pure functions that read state and return effects. They never mutate state or perform I/O directly.

### Determinism

Replaying the same events must always produce the same effects. The runtime validates this to catch bugs early.

### Snapshots

For long event histories, snapshots cache state at checkpoints to speed up replay.

## API Reference

### `replayWorkflow(workflow, events, options?)`

Replay events through a workflow's reducer to derive current state.

```typescript
import { replayWorkflow } from '@eventflow/runtime'
import { createWorkflow } from '@eventflow/core'

const workflow = createWorkflow({
  name: 'counter',
  version: 1,
  initialState: { count: 0 },
  reducer: (state, event) => {
    if (event.type === 'INCREMENTED') return { count: state.count + 1 }
    return state
  },
  reactors: {},
})

const result = replayWorkflow(workflow, [
  { type: 'INCREMENTED', payload: {}, metadata: { eventId: '1', timestamp: new Date() } },
  { type: 'INCREMENTED', payload: {}, metadata: { eventId: '2', timestamp: new Date() } },
])

console.log(result.state.count) // 2
console.log(result.version) // 1
```

**Parameters:**
- `workflow` (WorkflowDefinition): The workflow to replay
- `events` (EventEnvelope[]): Events to apply
- `options?` (ReplayOptions): Optional snapshot to start from

**Returns:** `ReplayResult<T>` with `state`, `version`, `eventCount`

### `executeReactors(workflow, event, state)`

Run reactors for a specific event and return effects.

```typescript
import { executeReactors } from '@eventflow/runtime'

const result = await executeReactors(
  workflow,
  { type: 'ORDER_PLACED', payload: { orderId: '123' }, metadata: { ... } },
  { status: 'pending' }
)

console.log(result.effects) // Array of Effect objects
console.log(result.errors) // Array of any reactor errors
```

**Parameters:**
- `workflow` (WorkflowDefinition<T>): The workflow definition
- `event` (EventEnvelope): The triggering event
- `state` (T): Current workflow state

**Returns:** `Promise<ExecuteReactorsResult>` with `effects` and `errors`

### `interpretEffects(effects, handlers)`

Interpret a list of effects by calling registered handlers.

```typescript
import { interpretEffects } from '@eventflow/runtime'
import type { EffectHandlers } from '@eventflow/runtime'

const handlers: EffectHandlers = {
  emit: async (effect) => {
    console.log('Emitting event:', effect.eventType)
    // Append to event store
  },
  schedule: async (effect) => {
    console.log('Scheduling event:', effect.event.type, 'at', effect.runAt)
    // Insert into scheduled_events table
  },
  log: async (effect) => {
    console.log(`[${effect.level}]`, effect.message, effect.context)
  },
  // ... other handlers
}

await interpretEffects(
  [
    { kind: 'emit', eventType: 'USER_NOTIFIED', payload: {} },
    { kind: 'log', level: 'info', message: 'Processing complete' },
  ],
  handlers
)
```

**Parameters:**
- `effects` (Effect[]): Effects to interpret
- `handlers` (EffectHandlers): Map of effect kind to handler function

**Returns:** `Promise<void>`

### `assertDeterministic(previous, current)`

Verify that replay produced the same effects (throws on mismatch).

```typescript
import { assertDeterministic } from '@eventflow/runtime'

const previousEffects = [
  { kind: 'emit', eventType: 'COMPLETED', payload: {} },
]

const currentEffects = [
  { kind: 'emit', eventType: 'COMPLETED', payload: {} },
]

assertDeterministic(previousEffects, currentEffects) // OK

const divergedEffects = [
  { kind: 'emit', eventType: 'FAILED', payload: {} }, // Different!
]

assertDeterministic(previousEffects, divergedEffects) // Throws DeterminismError
```

**Parameters:**
- `previous` (Effect[]): Expected effects from previous run
- `current` (Effect[]): Actual effects from current run

**Returns:** `void` (throws `DeterminismError` on mismatch)

### `shouldSnapshot(config, eventCount)`

Determine if a snapshot should be taken.

```typescript
import { shouldSnapshot } from '@eventflow/runtime'

const config = { frequency: 100, minEvents: 50 }

shouldSnapshot(config, 25) // false
shouldSnapshot(config, 100) // true
shouldSnapshot(config, 150) // false
shouldSnapshot(config, 200) // true
```

**Parameters:**
- `config` (SnapshotConfig): Snapshot configuration
  - `frequency` (number): Take snapshot every N events
  - `minEvents` (number): Minimum events before first snapshot
- `eventCount` (number): Total event count

**Returns:** `boolean`

### `makeIdempotencyKey(workflowId, actionType, payload)`

Generate a deterministic idempotency key for deduplication.

```typescript
import { makeIdempotencyKey } from '@eventflow/runtime'

const key1 = makeIdempotencyKey('wf-123', 'PLACE_ORDER', { orderId: '456' })
const key2 = makeIdempotencyKey('wf-123', 'PLACE_ORDER', { orderId: '456' })

console.log(key1 === key2) // true (same inputs → same key)
```

**Parameters:**
- `workflowId` (string): Workflow instance ID
- `actionType` (string): Action type
- `payload` (unknown): Action payload

**Returns:** `string` — SHA-256 hash of inputs

## Usage Example

### Full Replay and Execution Flow

```typescript
import { 
  replayWorkflow, 
  executeReactors, 
  interpretEffects, 
  assertDeterministic 
} from '@eventflow/runtime'
import { createWorkflow, emit } from '@eventflow/core'

// Define workflow
const orderWorkflow = createWorkflow({
  name: 'order',
  version: 1,
  initialState: { status: 'pending', items: 0 },
  reducer: (state, event) => {
    switch (event.type) {
      case 'ITEM_ADDED':
        return { ...state, items: state.items + 1 }
      case 'ORDER_COMPLETED':
        return { ...state, status: 'completed' }
      default:
        return state
    }
  },
  reactors: {
    ITEM_ADDED: (event, state) => {
      if (state.items >= 3) return [emit('ORDER_COMPLETED', {})]
      return []
    },
  },
})

// Replay existing events
const existingEvents = [
  { type: 'ITEM_ADDED', payload: {}, metadata: { eventId: '1', timestamp: new Date() } },
  { type: 'ITEM_ADDED', payload: {}, metadata: { eventId: '2', timestamp: new Date() } },
]

const { state } = replayWorkflow(orderWorkflow, existingEvents)
console.log(state) // { status: 'pending', items: 2 }

// Execute reactors for new event
const newEvent = { 
  type: 'ITEM_ADDED', 
  payload: {}, 
  metadata: { eventId: '3', timestamp: new Date() } 
}

const newState = orderWorkflow.reducer(state, newEvent)
const { effects } = await executeReactors(orderWorkflow, newEvent, newState)

console.log(effects) 
// [{ kind: 'emit', eventType: 'ORDER_COMPLETED', payload: {} }]

// Verify determinism (in tests)
const { effects: replayEffects } = await executeReactors(
  orderWorkflow, 
  newEvent, 
  newState
)
assertDeterministic(effects, replayEffects) // OK
```

### Snapshot-Assisted Replay

```typescript
import { replayWorkflow, shouldSnapshot } from '@eventflow/runtime'

const snapshotConfig = { frequency: 100, minEvents: 50 }

// Load snapshot if available
const snapshot = await db.getLatestSnapshot('wf-123')

// Replay only events after snapshot
const eventsAfterSnapshot = await db.getEventsSince(
  'wf-123', 
  snapshot?.sequenceNumber || 0
)

const { state } = replayWorkflow(orderWorkflow, eventsAfterSnapshot, {
  initialState: snapshot?.state,
  fromSequence: snapshot?.sequenceNumber,
})

// Check if new snapshot needed
const totalEvents = (snapshot?.sequenceNumber || 0) + eventsAfterSnapshot.length
if (shouldSnapshot(snapshotConfig, totalEvents)) {
  await db.saveSnapshot('wf-123', state, totalEvents)
}
```

## TypeScript Support

All types are fully exported:

```typescript
import type {
  ReplayResult,
  ReplayOptions,
  ExecuteReactorsResult,
  EffectHandlers,
  SnapshotConfig,
} from '@eventflow/runtime'
```

---

**Part of [EventFlow](../../README.md)** — Event-sourced workflow orchestration on PostgreSQL
