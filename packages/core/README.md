# @eventflow/core

> Core types, workflow definitions, and effect builders for EventFlow

## Installation

```bash
pnpm add @eventflow/core
```

## Overview

`@eventflow/core` is the foundation of EventFlow. It provides the core abstractions for defining workflows, actions, and effects without any runtime dependencies. This package contains only types and pure functions — no I/O, no database, no side effects.

## Key Concepts

### Workflows

A workflow is a state machine defined by:
- **Initial state**: The starting state of the workflow
- **Reducer**: A pure function `(state, event) => newState` that derives state from events
- **Reactors**: Event handlers that produce effects in response to events

### Effects

Effects are **descriptive** (not executable). They describe what should happen — the runtime interprets them later. This enables:
- Deterministic replay
- Testing without mocks
- Time travel debugging

Available effects: `emit`, `schedule`, `retry`, `action`, `signal`, `pause`, `log`, `noop`

### Actions

Actions are the entry points to workflows. They validate input, then emit one or more events.

## API Reference

### `createWorkflow(options)`

Creates a workflow definition.

```typescript
import { createWorkflow, emit } from '@eventflow/core'

interface OrderState {
  status: 'pending' | 'paid' | 'shipped'
  total: number
}

const orderWorkflow = createWorkflow<OrderState>({
  name: 'order',
  version: 1,
  initialState: { status: 'pending', total: 0 },
  
  reducer: (state, event) => {
    switch (event.type) {
      case 'ORDER_PLACED':
        return { ...state, total: event.payload.amount }
      case 'PAYMENT_RECEIVED':
        return { ...state, status: 'paid' }
      case 'ORDER_SHIPPED':
        return { ...state, status: 'shipped' }
      default:
        return state
    }
  },
  
  reactors: {
    PAYMENT_RECEIVED: (event, state) => [
      emit('ORDER_SHIPPED', { trackingId: 'TRACK-123' })
    ],
  },
})
```

**Parameters:**
- `name` (string): Unique workflow name
- `version` (number): Schema version (must be positive integer)
- `initialState` (T): Starting state
- `reducer` (ReducerFn<T>): Pure state transition function
- `reactors` (ReactorMap<T>): Event-to-effect mappings

**Returns:** Frozen `WorkflowDefinition<T>` object

### `defineAction(options)`

Creates an action definition with validation.

```typescript
import { defineAction, emit } from '@eventflow/core'
import { z } from 'zod'

const placeOrder = defineAction({
  type: 'PLACE_ORDER',
  schema: z.object({
    items: z.array(z.string()),
    total: z.number().positive(),
  }),
  handle: async (payload, ctx) => [
    emit('ORDER_PLACED', { 
      orderId: ctx.workflowId,
      items: payload.items,
      amount: payload.total 
    }),
  ],
})
```

**Parameters:**
- `type` (string): Action identifier
- `schema` (z.ZodSchema): Zod schema for validation
- `handle` (function): Async handler that returns effects

**Returns:** `ActionDefinition<T>` object

### Effect Builders

All effect builders return plain objects — they don't execute anything.

#### `emit(type, payload)`

Emit a new event to the workflow.

```typescript
import { emit } from '@eventflow/core'

emit('USER_REGISTERED', { userId: '123', email: 'user@example.com' })
```

#### `schedule(event, runAt)`

Schedule an event for future delivery.

```typescript
import { schedule } from '@eventflow/core'

schedule(
  { type: 'REMINDER_DUE', payload: { text: 'Follow up' } },
  new Date(Date.now() + 86400000) // 24 hours from now
)
```

#### `retry(effect, options?)`

Wrap an effect with retry logic.

```typescript
import { retry, action } from '@eventflow/core'

retry(
  action('CALL_API', { url: 'https://api.example.com' }),
  { maxAttempts: 3, backoff: 'exponential' }
)
```

**Options:**
- `maxAttempts` (number): Max retry count (default: 3)
- `backoff` ('constant' | 'linear' | 'exponential'): Backoff strategy

#### `action(type, payload)`

Dispatch another action (for child workflows or fan-out).

```typescript
import { action } from '@eventflow/core'

action('SEND_EMAIL', { to: 'user@example.com', subject: 'Welcome' })
```

#### `signal(signalId, payload?)`

Wait for an external signal (human approval, webhook, etc).

```typescript
import { signal } from '@eventflow/core'

signal('approval-required', { approver: 'manager@example.com' })
```

#### `pause()`

Pause the workflow until manually resumed.

```typescript
import { pause } from '@eventflow/core'

pause()
```

#### `log(level, message, context?)`

Emit a structured log entry.

```typescript
import { log } from '@eventflow/core'

log('info', 'Order processed', { orderId: '123', total: 99.99 })
```

#### `noop()`

No-op effect (useful for testing).

```typescript
import { noop } from '@eventflow/core'

noop()
```

## Error Classes

All errors extend `EventFlowError` with a `code` property.

```typescript
import { ValidationError, DeterminismError, ConcurrencyError, ReactorError } from '@eventflow/core'

throw new ValidationError('Invalid input', { field: 'email' })
```

- **`ValidationError`**: Schema validation failed
- **`DeterminismError`**: Replay produced different events
- **`ConcurrencyError`**: Concurrent modification conflict
- **`ReactorError`**: Reactor threw an exception

## Usage Example

```typescript
import { createWorkflow, defineAction, emit, schedule } from '@eventflow/core'
import { z } from 'zod'

// Define state
interface TrialState {
  userId: string
  status: 'active' | 'expired'
  expiresAt: Date
}

// Create workflow
const trialWorkflow = createWorkflow<TrialState>({
  name: 'trial',
  version: 1,
  initialState: { userId: '', status: 'active', expiresAt: new Date() },
  
  reducer: (state, event) => {
    switch (event.type) {
      case 'TRIAL_STARTED':
        return { 
          ...state, 
          userId: event.payload.userId,
          expiresAt: event.payload.expiresAt 
        }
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
    ],
  },
})

// Define action
const startTrial = defineAction({
  type: 'START_TRIAL',
  schema: z.object({ userId: z.string().uuid() }),
  handle: async (payload) => {
    const expiresAt = new Date(Date.now() + 14 * 86400000) // 14 days
    return [emit('TRIAL_STARTED', { userId: payload.userId, expiresAt })]
  },
})
```

## TypeScript Support

All types are fully exported:

```typescript
import type {
  WorkflowDefinition,
  ActionDefinition,
  Effect,
  EmitEffect,
  ScheduleEffect,
  ActionContext,
  ReactorFn,
  ReducerFn,
  WorkflowInstance,
  WorkflowStatus,
} from '@eventflow/core'
```

---

**Part of [EventFlow](../../README.md)** — Event-sourced workflow orchestration on PostgreSQL
