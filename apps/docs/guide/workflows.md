# Workflows

Deep dive into defining, composing, and orchestrating workflows with EventFlow.

## Creating Workflows

Use `createWorkflow()` from `@eventflow/core`:

```ts
import { createWorkflow, emit, schedule } from '@eventflow/core'
import type { EventEnvelope, WorkflowDefinition } from '@eventflow/core'

interface MyState {
  status: string
  data: unknown
}

const myWorkflow: WorkflowDefinition<MyState> = createWorkflow({
  name: 'my-workflow',
  version: 1,
  initialState: { status: 'pending', data: null },
  reducer: (state, event) => {
    // Derive state from events
    return state
  },
  reactors: {
    // Handle side effects
  },
})
```

## Configuration Options

```ts
interface CreateWorkflowOptions<State> {
  name: string                      // Unique workflow identifier
  version: number                   // Schema version
  initialState: State               // Starting state
  reducer: ReducerFn<State>         // Pure state derivation
  reactors: ReactorMap<State>       // Side-effect handlers
  snapshotConfig?: SnapshotConfig   // Optional snapshotting
}
```

## State Design Patterns

### Tagged Union States

Use TypeScript discriminated unions for complex state machines:

```ts
type OrderState =
  | { status: 'pending'; orderId: string }
  | { status: 'paid'; orderId: string; paymentId: string }
  | { status: 'shipped'; orderId: string; paymentId: string; trackingNumber: string }
  | { status: 'delivered'; orderId: string; paymentId: string; trackingNumber: string; deliveredAt: Date }

const reducer = (state: OrderState, event: EventEnvelope): OrderState => {
  switch (event.type) {
    case 'PAYMENT_RECEIVED':
      if (state.status === 'pending') {
        return { 
          ...state, 
          status: 'paid', 
          paymentId: event.payload.paymentId 
        }
      }
      return state
    default:
      return state
  }
}
```

### Nested State

```ts
interface VentureState {
  metadata: {
    createdAt: Date
    updatedAt: Date
  }
  validation: {
    status: 'pending' | 'validating' | 'completed'
    scores: Array<{ dimension: string; score: number }>
  }
  approval: {
    requested: boolean
    approvedBy: string | null
  }
}
```

### Collections

```ts
interface TaskState {
  tasks: Record<string, { id: string; status: string; result: unknown }>
}

const reducer = (state: TaskState, event: EventEnvelope): TaskState => {
  if (event.type === 'TASK_COMPLETED') {
    return {
      ...state,
      tasks: {
        ...state.tasks,
        [event.payload.taskId]: {
          ...state.tasks[event.payload.taskId],
          status: 'completed',
          result: event.payload.result,
        },
      },
    }
  }
  return state
}
```

## Reducer Patterns

### Switch Statement (Recommended)

```ts
const reducer = (state: State, event: EventEnvelope): State => {
  switch (event.type) {
    case 'EVENT_A':
      return { ...state, field: event.payload.value }
    case 'EVENT_B':
      return { ...state, otherField: event.payload.otherValue }
    default:
      return state
  }
}
```

### Reducer Map

```ts
const reducers: Record<string, (state: State, payload: unknown) => State> = {
  EVENT_A: (state, payload) => ({ ...state, field: payload.value }),
  EVENT_B: (state, payload) => ({ ...state, otherField: payload.otherValue }),
}

const reducer = (state: State, event: EventEnvelope): State => {
  const handler = reducers[event.type]
  return handler ? handler(state, event.payload) : state
}
```

### Immer (for complex updates)

```ts
import { produce } from 'immer'

const reducer = produce((draft: State, event: EventEnvelope) => {
  switch (event.type) {
    case 'ITEM_ADDED':
      draft.items.push(event.payload.item)
      break
    case 'ITEM_REMOVED':
      const index = draft.items.findIndex(i => i.id === event.payload.itemId)
      if (index !== -1) draft.items.splice(index, 1)
      break
  }
})
```

## Reactor Patterns

### Fan-Out

Emit multiple events from a single trigger:

```ts
const reactors = {
  TASK_SUBMITTED: (event, state) => [
    emit('WORKER_1_DISPATCHED', { task: state.task }),
    emit('WORKER_2_DISPATCHED', { task: state.task }),
    emit('WORKER_3_DISPATCHED', { task: state.task }),
    schedule('TASK_TIMEOUT', { delay: '5m' }),
  ],
}
```

### Fan-In

Wait for multiple events before proceeding:

```ts
const reactors = {
  WORKER_COMPLETED: (event, state) => {
    const completedWorkers = Object.values(state.workers).filter(w => w.status === 'completed')
    if (completedWorkers.length === 3) {
      return [emit('ALL_WORKERS_COMPLETED', { results: completedWorkers })]
    }
    return []
  },
}
```

### Saga Pattern

Coordinate long-running transactions with compensations:

```ts
const reactors = {
  ORDER_PLACED: () => [
    emit('PAYMENT_RESERVED', {}),
    emit('INVENTORY_RESERVED', {}),
  ],
  PAYMENT_FAILED: () => [
    emit('INVENTORY_RELEASED', {}),  // Compensate
    emit('ORDER_CANCELLED', { reason: 'Payment failed' }),
  ],
}
```

### Human-in-the-Loop

Pause workflows for human approval:

```ts
const reactors = {
  VALIDATION_COMPLETED: (event, state) => {
    if (state.finalScore < 70) {
      return [
        emit('HUMAN_REVIEW_REQUESTED', { reason: 'Low score' }),
        signal.wait('HUMAN_APPROVED', { timeout: '24h' }),
      ]
    }
    return [emit('AUTO_APPROVED', {})]
  },
  'signal:HUMAN_APPROVED': () => [
    emit('VALIDATION_APPROVED', {}),
  ],
  'signal:HUMAN_REJECTED': () => [
    emit('VALIDATION_REJECTED', {}),
  ],
}
```

## Async Reactors

Reactors can be async for calling external services:

```ts
const reactors = {
  ORDER_PLACED: async (event, state) => {
    const result = await fetch('https://api.stripe.com/charges', {
      method: 'POST',
      body: JSON.stringify({ amount: state.total }),
    })
    const charge = await result.json()
    return [emit('PAYMENT_CHARGED', { chargeId: charge.id })]
  },
}
```

**Caution**: Async reactors are NOT run during replay. Effects are stored and re-executed only during live processing.

## Snapshotting

For workflows with thousands of events, snapshotting improves replay performance:

```ts
const myWorkflow = createWorkflow({
  name: 'my-workflow',
  version: 1,
  initialState,
  reducer,
  reactors,
  snapshotConfig: {
    enabled: true,
    interval: 100,  // Snapshot every 100 events
  },
})
```

EventFlow automatically:
1. Loads the latest snapshot
2. Replays only events after the snapshot
3. Periodically saves new snapshots

## Workflow Versioning

When changing workflow schemas, increment the version:

```ts
// v1
const myWorkflowV1 = createWorkflow({
  name: 'my-workflow',
  version: 1,
  initialState: { count: 0 },
  // ...
})

// v2 (new field)
const myWorkflowV2 = createWorkflow({
  name: 'my-workflow',
  version: 2,
  initialState: { count: 0, newField: null },
  // ...
})
```

Use upcasters to migrate events from v1 → v2 (see [Events](/guide/events)).

## Multi-Tenant Workflows

All workflows are isolated by `tenantId`:

```ts
const workflowId = await client.dispatch({
  workflowName: 'order-fulfillment',
  action: { type: 'ORDER_PLACED', payload: { orderId: 'ORD-123' } },
  tenantId: 'acme-corp',  // Tenant isolation
})
```

Queries are tenant-scoped:

```ts
const state = await client.getState(workflowId)
// Only returns data for the workflow's tenant
```

## Workflow Composition

### Parent-Child Workflows

```ts
const parentWorkflow = createWorkflow({
  name: 'parent',
  version: 1,
  initialState: { childWorkflowIds: [] },
  reducer: (state, event) => {
    if (event.type === 'CHILD_SPAWNED') {
      return {
        ...state,
        childWorkflowIds: [...state.childWorkflowIds, event.payload.childId],
      }
    }
    return state
  },
  reactors: {
    PARENT_STARTED: () => [
      action('child-workflow', { type: 'START', payload: { taskId: '1' } }),
      action('child-workflow', { type: 'START', payload: { taskId: '2' } }),
    ],
    CHILD_COMPLETED: (event, state) => {
      if (state.childWorkflowIds.length >= 2) {
        return [emit('ALL_CHILDREN_COMPLETED', {})]
      }
      return []
    },
  },
})
```

### Signal-Based Coordination

```ts
// Workflow A
const workflowA = createWorkflow({
  reactors: {
    TASK_COMPLETED: () => [
      // Signal workflow B
      emit('SIGNAL_TO_B', { data: 'result' }),
    ],
  },
})

// Workflow B
const workflowB = createWorkflow({
  reactors: {
    'signal:FROM_A': (event) => [
      emit('RECEIVED_FROM_A', { data: event.payload.data }),
    ],
  },
})
```

## Error Handling

### Retry with Backoff

```ts
const reactors = {
  API_CALL_FAILED: () => [
    retry({ 
      maxAttempts: 3, 
      backoff: 'exponential',
      baseDelay: 1000,
    }),
  ],
}
```

### Circuit Breaker

```ts
const reactors = {
  API_CALL_FAILED: (event, state) => {
    if (state.failureCount >= 5) {
      return [
        emit('CIRCUIT_OPENED', {}),
        pause(),  // Stop processing
      ]
    }
    return [retry({ maxAttempts: 1 })]
  },
}
```

### Dead Letter Queue

Failed events are automatically moved to `dead_letter_queue` table after max retries.

## Best Practices

1. **Keep reducers pure** — No side effects, no async
2. **Use typed state** — Leverage TypeScript for safety
3. **Snapshot long workflows** — Improve replay performance
4. **Version workflows** — Plan for schema evolution
5. **Isolate tenants** — Always use `tenantId`
6. **Test with harness** — Use `createTestHarness()` for unit tests
7. **Monitor metrics** — Use `@eventflow/observability`

## Next Steps

- [Events](/guide/events) — Define event schemas
- [Reducers](/guide/reducers) — Write safe reducers
- [Reactors](/guide/reactors) — Handle side effects
- [Testing](/guide/testing) — Test your workflows
