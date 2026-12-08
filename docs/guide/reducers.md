# Reducers

Reducers are pure functions that derive workflow state from events. They are the heart of EventFlow's deterministic state management.

## What is a Reducer?

A reducer has this signature:

```ts
type ReducerFn<State> = (state: State, event: EventEnvelope) => State
```

It takes the **current state** and a **new event**, then returns the **next state**.

## Rules for Reducers

Reducers MUST be:

1. **Pure** — Same inputs always produce same output
2. **Synchronous** — No `async`, no promises, no callbacks
3. **Deterministic** — No `Date.now()`, `Math.random()`, or external I/O
4. **Side-effect free** — No mutation, logging, network calls, or database writes

## Valid Reducer Examples

### Basic Pattern

```ts
const reducer = (state: OrderState, event: EventEnvelope): OrderState => {
  switch (event.type) {
    case 'ORDER_PLACED':
      return { ...state, status: 'pending', orderId: event.payload.orderId }
    case 'PAYMENT_RECEIVED':
      return { ...state, status: 'paid' }
    case 'ORDER_SHIPPED':
      return { ...state, status: 'shipped' }
    default:
      return state
  }
}
```

### With Payload Destructuring

```ts
const reducer = (state: State, event: EventEnvelope): State => {
  const { type, payload } = event
  
  switch (type) {
    case 'ITEM_ADDED':
      return { ...state, items: [...state.items, payload.item] }
    case 'ITEM_REMOVED':
      return { ...state, items: state.items.filter(i => i.id !== payload.itemId) }
    default:
      return state
  }
}
```

### With Nested State Updates

```ts
const reducer = (state: VentureState, event: EventEnvelope): VentureState => {
  switch (event.type) {
    case 'SCORE_RECEIVED':
      return {
        ...state,
        validation: {
          ...state.validation,
          scores: [...state.validation.scores, event.payload.score],
        },
      }
    default:
      return state
  }
}
```

## Invalid Reducer Examples

### ❌ Async Operations

```ts
// WRONG: Async reducers are not allowed
const reducer = async (state, event) => {
  const data = await fetch('https://api.example.com')  // ❌
  return { ...state, data }
}
```

### ❌ Non-Deterministic Operations

```ts
// WRONG: Date.now() is non-deterministic
const reducer = (state, event) => {
  if (event.type === 'ORDER_PLACED') {
    return { ...state, timestamp: Date.now() }  // ❌
  }
  return state
}

// WRONG: Math.random() is non-deterministic
const reducer = (state, event) => {
  if (event.type === 'TICKET_ASSIGNED') {
    return { ...state, agentId: Math.random() > 0.5 ? 'agent-1' : 'agent-2' }  // ❌
  }
  return state
}
```

### ❌ Side Effects

```ts
// WRONG: Logging is a side effect
const reducer = (state, event) => {
  console.log('Processing event:', event.type)  // ❌
  return state
}

// WRONG: Database writes are side effects
const reducer = (state, event) => {
  db.insert('audit_log').values({ event: event.type })  // ❌
  return state
}
```

### ❌ Mutation

```ts
// WRONG: Mutating state
const reducer = (state, event) => {
  state.items.push(event.payload.item)  // ❌
  return state
}

// CORRECT: Immutable update
const reducer = (state, event) => {
  return { ...state, items: [...state.items, event.payload.item] }  // ✅
}
```

## Determinism Checker

EventFlow can verify reducers are deterministic:

```ts
import { assertDeterministic } from '@eventflow/runtime'

const events = [
  { type: 'EVENT_A', payload: { value: 1 } },
  { type: 'EVENT_B', payload: { value: 2 } },
]

// This will throw if the reducer is non-deterministic
assertDeterministic(myReducer, initialState, events)
```

How it works:
1. Replays events twice
2. Compares final states
3. Throws `DeterminismError` if states differ

Use this in tests to catch non-deterministic bugs early.

## Handling Timestamps

Since `Date.now()` is non-deterministic, store timestamps in events:

```ts
// ❌ WRONG
const reducer = (state, event) => {
  if (event.type === 'ORDER_PLACED') {
    return { ...state, placedAt: Date.now() }  // Non-deterministic
  }
  return state
}

// ✅ CORRECT
const reducer = (state, event) => {
  if (event.type === 'ORDER_PLACED') {
    return { ...state, placedAt: event.payload.placedAt }  // From event
  }
  return state
}
```

Or use `event.timestamp`:

```ts
const reducer = (state, event) => {
  if (event.type === 'ORDER_PLACED') {
    return { ...state, placedAt: event.timestamp }
  }
  return state
}
```

## Handling IDs

Generate IDs in reactors (side effects), not reducers:

```ts
// ❌ WRONG
const reducer = (state, event) => {
  if (event.type === 'ITEM_ADDED') {
    return { ...state, items: [...state.items, { id: uuid(), name: event.payload.name }] }  // ❌
  }
  return state
}

// ✅ CORRECT
const reactors = {
  ITEM_ADDED: (event) => [
    emit('ITEM_CREATED', { id: uuid(), name: event.payload.name }),  // Generate ID here
  ],
}

const reducer = (state, event) => {
  if (event.type === 'ITEM_CREATED') {
    return { ...state, items: [...state.items, { id: event.payload.id, name: event.payload.name }] }
  }
  return state
}
```

## Reducer Composition

Break complex reducers into smaller functions:

```ts
const reduceOrder = (state: State, event: EventEnvelope): State => {
  if (event.type.startsWith('ORDER_')) {
    // Handle order events
    return state
  }
  return state
}

const reducePayment = (state: State, event: EventEnvelope): State => {
  if (event.type.startsWith('PAYMENT_')) {
    // Handle payment events
    return state
  }
  return state
}

const reducer = (state: State, event: EventEnvelope): State => {
  let nextState = reduceOrder(state, event)
  nextState = reducePayment(nextState, event)
  return nextState
}
```

## Using Immer for Complex Updates

For deeply nested state, use Immer:

```ts
import { produce } from 'immer'

const reducer = produce((draft: State, event: EventEnvelope) => {
  switch (event.type) {
    case 'ITEM_ADDED':
      draft.items.push(event.payload.item)
      break
    case 'ITEM_QUANTITY_UPDATED':
      const item = draft.items.find(i => i.id === event.payload.itemId)
      if (item) item.quantity = event.payload.quantity
      break
  }
})
```

Immer handles immutability automatically.

## Type Safety

Use TypeScript to ensure type-safe reducers:

```ts
type Event = 
  | { type: 'ORDER_PLACED'; payload: { orderId: string } }
  | { type: 'PAYMENT_RECEIVED'; payload: { paymentId: string } }

const reducer = (state: State, event: Event): State => {
  switch (event.type) {
    case 'ORDER_PLACED':
      return { ...state, orderId: event.payload.orderId }  // ✅ Type-safe
    case 'PAYMENT_RECEIVED':
      return { ...state, paymentId: event.payload.paymentId }  // ✅ Type-safe
    default:
      return state
  }
}
```

## Testing Reducers

Reducers are pure functions, so testing is trivial:

```ts
import { describe, it, expect } from 'vitest'

describe('Order Reducer', () => {
  it('should transition to paid when payment received', () => {
    const initialState = { status: 'pending', paymentId: null }
    const event = { type: 'PAYMENT_RECEIVED', payload: { paymentId: 'PAY-123' } }
    
    const nextState = reducer(initialState, event)
    
    expect(nextState.status).toBe('paid')
    expect(nextState.paymentId).toBe('PAY-123')
  })
  
  it('should be deterministic', () => {
    const events = [
      { type: 'ORDER_PLACED', payload: { orderId: 'ORD-1' } },
      { type: 'PAYMENT_RECEIVED', payload: { paymentId: 'PAY-1' } },
    ]
    
    assertDeterministic(reducer, initialState, events)
  })
})
```

## Best Practices

1. **Always return immutable updates** — Use spread operators or Immer
2. **Never call Date.now() or Math.random()** — Store values in events
3. **Keep reducers focused** — One responsibility per function
4. **Use TypeScript** — Catch type errors at compile time
5. **Test determinism** — Use `assertDeterministic()` in tests
6. **Compose reducers** — Break complex logic into smaller functions
7. **Default to returning state** — Handle unknown events gracefully

## Next Steps

- [Reactors](/guide/reactors) — Handle side effects
- [Effects](/guide/effects) — All effect types
- [Testing](/guide/testing) — Test reducers and workflows
