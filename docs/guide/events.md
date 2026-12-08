# Events

Events are the backbone of EventFlow. They capture what happened, when, and why.

## Event Structure

Every event follows a standard envelope:

```ts
interface EventEnvelope {
  id: string                    // UUID
  workflowId: string            // Workflow instance
  tenantId: string              // Multi-tenancy
  type: string                  // Event type (e.g., 'ORDER_PLACED')
  payload: unknown              // Event data
  version: number               // Schema version
  sequenceNumber: number        // Order within workflow
  timestamp: Date               // When it occurred
  causedBy: string | null       // Parent event ID
  metadata: EventMetadata       // Correlation, replay flags, etc.
}

interface EventMetadata {
  correlationId?: string
  causationId?: string
  userId?: string
  isReplay?: boolean
  tags?: Record<string, string>
}
```

## Defining Events with Schemas

Use `@eventflow/events` to define typed, validated events:

```ts
import { defineEvents } from '@eventflow/events'
import { z } from 'zod'

export const orderEvents = defineEvents({
  ORDER_PLACED: {
    version: 1,
    schema: z.object({
      orderId: z.string().uuid(),
      items: z.array(z.object({
        sku: z.string(),
        quantity: z.number().int().positive(),
        price: z.number().positive(),
      })),
      total: z.number().positive(),
    }),
  },
  
  PAYMENT_RECEIVED: {
    version: 1,
    schema: z.object({
      paymentId: z.string(),
      amount: z.number(),
      method: z.enum(['credit_card', 'paypal', 'bank_transfer']),
    }),
  },
  
  ORDER_SHIPPED: {
    version: 1,
    schema: z.object({
      trackingNumber: z.string(),
      carrier: z.string(),
      estimatedDelivery: z.string().datetime(),
    }),
  },
})
```

## Event Validation

Validate event payloads before appending:

```ts
import { validateEventPayload } from '@eventflow/events'

const result = validateEventPayload(
  orderEvents,
  'ORDER_PLACED',
  {
    orderId: '123',
    items: [{ sku: 'ABC', quantity: 2, price: 19.99 }],
    total: 39.98,
  }
)

if (!result.success) {
  console.error('Validation failed:', result.error)
}
```

## Event Naming Conventions

Events should be:

- **Past tense** — `ORDER_PLACED`, not `PLACE_ORDER`
- **Specific** — `PAYMENT_RECEIVED`, not `UPDATED`
- **Domain-focused** — Use business terminology
- **Immutable** — Once emitted, never changed

Good examples:
- `INVOICE_GENERATED`
- `USER_REGISTERED`
- `SUBSCRIPTION_RENEWED`
- `VALIDATION_COMPLETED`

Bad examples:
- `PROCESS` (not past tense)
- `UPDATED` (too generic)
- `handlePayment` (imperative, not event)

## Event Versioning

When event schemas evolve, increment the version:

```ts
export const orderEvents = defineEvents({
  // v1 (original)
  ORDER_PLACED: {
    version: 1,
    schema: z.object({
      orderId: z.string(),
      items: z.array(z.object({ sku: z.string(), quantity: z.number() })),
    }),
  },
  
  // v2 (added total field)
  ORDER_PLACED: {
    version: 2,
    schema: z.object({
      orderId: z.string(),
      items: z.array(z.object({ sku: z.string(), quantity: z.number() })),
      total: z.number(),  // New field
    }),
  },
})
```

## Upcasters

**Upcasters** migrate old events to new schemas during replay:

```ts
import { createUpcasterPipeline } from '@eventflow/events'

const upcasters = createUpcasterPipeline([
  {
    eventType: 'ORDER_PLACED',
    fromVersion: 1,
    toVersion: 2,
    upcast: (event) => ({
      ...event,
      version: 2,
      payload: {
        ...event.payload,
        total: event.payload.items.reduce((sum, item) => sum + item.quantity * item.price, 0),
      },
    }),
  },
])

// Apply during replay
const upcastedEvent = upcasters.upcast(oldEvent)
```

### Chaining Upcasters

Upcasters can chain: v1 → v2 → v3

```ts
const upcasters = createUpcasterPipeline([
  { eventType: 'ORDER_PLACED', fromVersion: 1, toVersion: 2, upcast: v1ToV2 },
  { eventType: 'ORDER_PLACED', fromVersion: 2, toVersion: 3, upcast: v2ToV3 },
])

// Automatically migrates v1 → v3
```

## Event Sourcing Patterns

### Commands vs Events

- **Commands** — Imperative requests: `PlaceOrder`, `CancelSubscription`
- **Events** — Past-tense facts: `ORDER_PLACED`, `SUBSCRIPTION_CANCELLED`

EventFlow uses **Actions** (commands) → **Events** (facts):

```ts
// Action (command)
const placeOrder = defineAction({
  name: 'placeOrder',
  schema: z.object({ orderId: z.string(), items: z.array(...) }),
  toEvent: (payload) => ({ type: 'ORDER_PLACED', payload }),
})

// Event (fact)
emit('ORDER_PLACED', { orderId: '123', items: [...] })
```

### Event Granularity

Choose the right granularity:

**Too Fine-Grained:**
```ts
emit('ITEM_1_ADDED', {})
emit('ITEM_2_ADDED', {})
emit('ITEM_3_ADDED', {})
```

**Too Coarse-Grained:**
```ts
emit('ORDER_PROCESSED', { /* everything */ })
```

**Just Right:**
```ts
emit('ITEMS_ADDED', { items: [...] })
emit('PAYMENT_RECEIVED', { paymentId: '...' })
emit('ORDER_SHIPPED', { trackingNumber: '...' })
```

### Event Enrichment

Enrich events with contextual metadata:

```ts
emit('ORDER_PLACED', {
  orderId: '123',
  items: [...],
}, {
  metadata: {
    correlationId: 'req-456',
    userId: 'user-789',
    tags: { region: 'us-west', channel: 'mobile' },
  },
})
```

## Event Store Queries

Query events with `@eventflow/postgres`:

```ts
import { eventQueries } from '@eventflow/postgres'

// Get all events for a workflow
const events = await eventQueries.getEvents(db, workflowId)

// Get events by type
const paymentEvents = await eventQueries.getEventsByType(db, 'PAYMENT_RECEIVED')

// Get events in a time range
const recentEvents = await eventQueries.getEventsSince(db, new Date('2026-01-01'))
```

## Event Replay

Replay events to derive state:

```ts
import { replayWorkflow } from '@eventflow/runtime'

const result = await replayWorkflow({
  workflow: myWorkflow,
  events: events,
  initialState: myWorkflow.initialState,
})

console.log('Final state:', result.state)
console.log('Effects:', result.effects)
```

## Event Causality

Events track causality via `causedBy`:

```ts
// Original event
const event1 = { id: 'evt-1', type: 'ORDER_PLACED', causedBy: null }

// Caused by event1
const event2 = { id: 'evt-2', type: 'PAYMENT_REQUESTED', causedBy: 'evt-1' }

// Caused by event2
const event3 = { id: 'evt-3', type: 'PAYMENT_RECEIVED', causedBy: 'evt-2' }
```

This creates a **causality chain** for debugging and audit trails.

## Event Ordering

Events within a workflow are **totally ordered** by `sequenceNumber`:

```ts
[
  { sequenceNumber: 1, type: 'ORDER_PLACED' },
  { sequenceNumber: 2, type: 'PAYMENT_RECEIVED' },
  { sequenceNumber: 3, type: 'ORDER_SHIPPED' },
]
```

Across workflows, events are **partially ordered** by `timestamp`.

## Best Practices

1. **Use Zod schemas** — Validate all event payloads
2. **Version carefully** — Increment version when schema changes
3. **Write upcasters** — Enable backward compatibility
4. **Name events as facts** — Past tense, specific, immutable
5. **Enrich with metadata** — Correlation IDs, user context, tags
6. **Keep payloads small** — Store references, not large blobs
7. **Never delete events** — Append-only log is immutable

## Next Steps

- [Reducers](/guide/reducers) — Derive state from events
- [Reactors](/guide/reactors) — React to events with effects
- [Testing](/guide/testing) — Test event-driven workflows
