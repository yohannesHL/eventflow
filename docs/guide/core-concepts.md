# Core Concepts

EventFlow has six fundamental building blocks: **Workflows**, **Events**, **Reducers**, **Reactors**, **Effects**, and **Actions**. Understanding these concepts is essential to building robust event-sourced workflows.

## Workflows

A **workflow** is a state machine driven by events. It has:

- **Name** — Unique identifier (e.g., `order-fulfillment`)
- **Version** — Schema version for compatibility
- **Initial State** — Starting state for new instances
- **Reducer** — Pure function: `(state, event) => newState`
- **Reactors** — Side-effect handlers: `(event, state) => Effect[]`

```ts
import { createWorkflow } from '@eventflow/core'

const myWorkflow = createWorkflow({
  name: 'my-workflow',
  version: 1,
  initialState: { count: 0 },
  reducer: (state, event) => {
    if (event.type === 'INCREMENTED') {
      return { count: state.count + 1 }
    }
    return state
  },
  reactors: {
    INCREMENTED: (event, state) => {
      if (state.count >= 5) return [emit('THRESHOLD_REACHED', {})]
      return []
    },
  },
})
```

Each workflow instance is uniquely identified by `workflowId` and isolated by `tenantId`.

## Events

**Events** are immutable facts about what happened. They are:

- **Past tense** — `ORDER_PLACED`, not `PLACE_ORDER`
- **Immutable** — Once written, never changed
- **Append-only** — Always added to the end of the log
- **Versioned** — Schema evolution via upcasters

### Event Envelope

Every event is wrapped in an envelope:

```ts
interface EventEnvelope {
  id: string                    // UUID
  workflowId: string            // Workflow instance
  tenantId: string              // Multi-tenancy
  type: string                  // Event type
  payload: unknown              // Event data
  version: number               // Schema version
  sequenceNumber: number        // Order within workflow
  timestamp: Date               // When it occurred
  causedBy: string | null       // Parent event ID
  metadata: EventMetadata       // Correlation, replay flags, etc.
}
```

### Defining Events with Schemas

Use `@eventflow/events` to define typed events:

```ts
import { defineEvents } from '@eventflow/events'
import { z } from 'zod'

const orderEvents = defineEvents({
  ORDER_PLACED: {
    version: 1,
    schema: z.object({
      orderId: z.string(),
      items: z.array(z.object({ sku: z.string(), quantity: z.number() })),
    }),
  },
  PAYMENT_RECEIVED: {
    version: 1,
    schema: z.object({
      paymentId: z.string(),
      amount: z.number(),
    }),
  },
})
```

## Reducers

**Reducers** are pure functions that derive state from events. They must be:

- **Pure** — Same input always produces same output
- **Synchronous** — No `async`, no promises
- **Deterministic** — No `Date.now()`, `Math.random()`, or external I/O
- **Side-effect free** — No mutation, no logging, no network calls

```ts
type ReducerFn<State> = (state: State, event: EventEnvelope) => State
```

### Example

```ts
interface OrderState {
  status: 'pending' | 'paid' | 'shipped'
  total: number
}

const reducer = (state: OrderState, event: EventEnvelope): OrderState => {
  switch (event.type) {
    case 'ORDER_PLACED':
      return { ...state, status: 'pending' }
    case 'PAYMENT_RECEIVED':
      return { ...state, status: 'paid', total: event.payload.amount }
    case 'ORDER_SHIPPED':
      return { ...state, status: 'shipped' }
    default:
      return state
  }
}
```

### Why Determinism Matters

Determinism ensures that replaying events always produces the same state. EventFlow validates this with `assertDeterministic()`:

```ts
import { assertDeterministic } from '@eventflow/runtime'

// ✅ Safe
const safeReducer = (state, event) => ({ ...state, count: state.count + 1 })
assertDeterministic(safeReducer, initialState, events) // Passes

// ❌ Unsafe
const unsafeReducer = (state, event) => ({ ...state, timestamp: Date.now() })
assertDeterministic(unsafeReducer, initialState, events) // Throws
```

## Reactors

**Reactors** handle side effects. They:

- **Pattern match** on event types
- **Read state** (current state after event)
- **Return effects** (emit, schedule, log, etc.)
- **Can be async** (but only during interpretation, not replay)

```ts
type ReactorFn = (event: EventEnvelope, state: State) => Effect[] | Promise<Effect[]>
```

### Example

```ts
const reactors = {
  ORDER_PLACED: async (event, state) => {
    // Emit follow-up event
    return [emit('PAYMENT_REQUESTED', { amount: state.total })]
  },
  
  PAYMENT_RECEIVED: (event, state) => {
    // Schedule delayed event
    return [schedule('ORDER_SHIPPED', { delay: '1d' })]
  },
  
  ORDER_SHIPPED: (event, state) => {
    // Log for observability
    return [log('info', `Order ${state.orderId} shipped`)]
  },
}
```

### Replay Safety

Reactors can detect if they're running during replay and skip side effects:

```ts
const reactors = {
  PAYMENT_RECEIVED: (event, state) => {
    if (event.metadata.isReplay) {
      return [] // Skip during replay
    }
    return [callWebhook('https://example.com/webhook', state)]
  },
}
```

## Effects

**Effects** are declarative descriptors of side effects. They are returned by reactors and interpreted by the worker.

EventFlow has 8 effect types:

### 1. `emit(type, payload)`
Emit a new event immediately.

```ts
emit('ORDER_SHIPPED', { trackingNumber: 'TRK-123' })
```

### 2. `schedule(type, options)`
Schedule an event to fire in the future.

```ts
schedule('PAYMENT_TIMEOUT', { delay: '15m' })
schedule('DAILY_REPORT', { cron: '0 9 * * *' })
```

### 3. `retry(options)`
Retry the current reactor if it fails.

```ts
retry({ maxAttempts: 3, backoff: 'exponential' })
```

### 4. `action(workflow, action)`
Dispatch an action to another workflow.

```ts
action('invoice-workflow', { type: 'GENERATE_INVOICE', payload: { orderId: '123' } })
```

### 5. `signal.wait(signalType, options)`
Pause until a signal arrives.

```ts
signal.wait('HUMAN_APPROVED', { timeout: '24h' })
```

### 6. `pause()`
Pause the workflow until manually resumed.

```ts
pause()
```

### 7. `log(level, message)`
Log for observability.

```ts
log('info', 'Processing completed')
log('error', 'Validation failed')
```

### 8. `noop()`
Explicitly do nothing (useful for testing).

```ts
noop()
```

## Actions

**Actions** are external triggers that start workflows or send signals. They are validated before being converted to events.

### Defining Actions

```ts
import { defineAction } from '@eventflow/core'
import { z } from 'zod'

export const placeOrder = defineAction({
  name: 'placeOrder',
  schema: z.object({
    orderId: z.string(),
    items: z.array(z.object({ sku: z.string(), quantity: z.number() })),
  }),
  toEvent: (payload) => ({
    type: 'ORDER_PLACED',
    payload,
  }),
})
```

### Dispatching Actions

```ts
import { createClient } from '@eventflow/client'

const client = createClient({ store })

const workflowId = await client.dispatch({
  workflowName: 'order-fulfillment',
  action: placeOrder({ orderId: 'ORD-123', items: [...] }),
  tenantId: 'tenant-1',
})
```

## Signals

**Signals** are external events sent to running workflows (e.g., human approval, webhook callback).

```ts
await client.sendSignal({
  workflowId,
  signal: { type: 'HUMAN_APPROVED', payload: { approvedBy: 'alice' } },
})
```

Reactors can listen for signals with the `signal:` prefix:

```ts
const reactors = {
  'signal:HUMAN_APPROVED': (event, state) => {
    return [emit('ORDER_APPROVED', { approvedBy: event.payload.approvedBy })]
  },
}
```

## Projections

**Projections** are read models built from the event stream (CQRS pattern).

```ts
import { createProjection } from '@eventflow/projections'

const orderSummary = createProjection({
  name: 'order-summary',
  version: 1,
  projector: async (event, db) => {
    if (event.type === 'ORDER_PLACED') {
      await db.insertInto('order_summary')
        .values({ orderId: event.payload.orderId, status: 'pending' })
        .execute()
    }
  },
})
```

## Putting It Together

Here's the full flow:

```
1. Client dispatches action
   ↓
2. Action validated → Event appended
   ↓
3. Worker polls for ready workflows
   ↓
4. Worker replays events → Derives state
   ↓
5. Worker runs reactors → Produces effects
   ↓
6. Worker interprets effects → Appends new events
   ↓
7. Loop back to step 3
```

## Next Steps

- [Workflows](/guide/workflows) — Deep dive into workflow patterns
- [Events](/guide/events) — Event schemas and versioning
- [Reducers](/guide/reducers) — Writing safe, deterministic reducers
- [Reactors](/guide/reactors) — Advanced reactor patterns
- [Effects](/guide/effects) — All effect types in detail
