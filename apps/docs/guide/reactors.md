# Reactors

Reactors handle side effects in EventFlow. They pattern-match on events and return declarative effects.

## What is a Reactor?

A reactor has this signature:

```ts
type ReactorFn<State> = (
  event: EventEnvelope, 
  state: State
) => Effect[] | Promise<Effect[]>
```

It takes an **event** and **current state**, then returns an array of **effects**.

## Defining Reactors

Reactors are defined in a map keyed by event type:

```ts
const reactors: ReactorMap<State> = {
  ORDER_PLACED: (event, state) => {
    return [
      emit('PAYMENT_REQUESTED', { amount: state.total }),
      schedule('PAYMENT_TIMEOUT', { delay: '15m' }),
    ]
  },
  
  PAYMENT_RECEIVED: (event, state) => {
    return [emit('ORDER_FULFILLED', {})]
  },
}
```

## Reactor Patterns

### Simple Event Emission

```ts
const reactors = {
  USER_REGISTERED: (event, state) => {
    return [emit('WELCOME_EMAIL_SENT', { email: state.email })]
  },
}
```

### Conditional Logic

```ts
const reactors = {
  SCORE_RECEIVED: (event, state) => {
    if (state.scores.length >= 3) {
      const avg = state.scores.reduce((sum, s) => sum + s, 0) / state.scores.length
      return [emit('VALIDATION_COMPLETED', { finalScore: avg })]
    }
    return []  // No effects
  },
}
```

### Fan-Out (Multiple Effects)

```ts
const reactors = {
  TASK_SUBMITTED: (event, state) => [
    emit('WORKER_1_DISPATCHED', { task: state.task }),
    emit('WORKER_2_DISPATCHED', { task: state.task }),
    emit('WORKER_3_DISPATCHED', { task: state.task }),
    schedule('TASK_TIMEOUT', { delay: '5m' }),
    log('info', `Task ${state.task} dispatched to 3 workers`),
  ],
}
```

### Async Reactors

Reactors can be async to call external services:

```ts
const reactors = {
  ORDER_PLACED: async (event, state) => {
    const response = await fetch('https://api.stripe.com/charges', {
      method: 'POST',
      headers: { 'Authorization': `Bearer ${process.env.STRIPE_KEY}` },
      body: JSON.stringify({ amount: state.total }),
    })
    const charge = await response.json()
    
    return [emit('PAYMENT_CHARGED', { chargeId: charge.id })]
  },
}
```

**Important**: Async reactors are **only executed during live processing**, not during replay. Effects are stored and re-interpreted.

### Replay Safety

Detect replay and skip side effects:

```ts
const reactors = {
  PAYMENT_RECEIVED: async (event, state) => {
    if (event.metadata.isReplay) {
      return []  // Skip during replay
    }
    
    // Call webhook only during live processing
    await fetch('https://example.com/webhook', {
      method: 'POST',
      body: JSON.stringify({ orderId: state.orderId }),
    })
    
    return [log('info', 'Webhook called')]
  },
}
```

## Signal Handling

Reactors can listen for signals with the `signal:` prefix:

```ts
const reactors = {
  VALIDATION_COMPLETED: (event, state) => {
    return [
      emit('HUMAN_REVIEW_REQUESTED', {}),
      signal.wait('HUMAN_APPROVED', { timeout: '24h' }),
    ]
  },
  
  'signal:HUMAN_APPROVED': (event, state) => {
    return [emit('ORDER_APPROVED', { approvedBy: event.payload.approvedBy })]
  },
  
  'signal:HUMAN_REJECTED': (event, state) => {
    return [emit('ORDER_REJECTED', { reason: event.payload.reason })]
  },
}
```

## Effect Types

Reactors can return 8 effect types:

### 1. `emit(type, payload)`

Emit a new event immediately.

```ts
emit('ORDER_SHIPPED', { trackingNumber: 'TRK-123' })
```

### 2. `schedule(type, options)`

Schedule a delayed event.

```ts
schedule('PAYMENT_TIMEOUT', { delay: '15m' })
schedule('DAILY_REPORT', { cron: '0 9 * * *' })
```

### 3. `retry(options)`

Retry the reactor on failure.

```ts
retry({ maxAttempts: 3, backoff: 'exponential' })
```

### 4. `action(workflow, action)`

Dispatch an action to another workflow.

```ts
action('invoice-workflow', { 
  type: 'GENERATE_INVOICE', 
  payload: { orderId: state.orderId } 
})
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
log('warn', 'Retry limit reached')
log('debug', JSON.stringify(state))
```

### 8. `noop()`

Explicitly do nothing.

```ts
noop()
```

## Error Handling

### Retry with Backoff

```ts
const reactors = {
  API_CALL: async (event, state) => {
    try {
      const response = await fetch('https://api.example.com')
      const data = await response.json()
      return [emit('API_SUCCESS', { data })]
    } catch (error) {
      return [
        log('error', `API call failed: ${error.message}`),
        retry({ maxAttempts: 3, backoff: 'exponential' }),
      ]
    }
  },
}
```

### Circuit Breaker

```ts
const reactors = {
  API_CALL_FAILED: (event, state) => {
    if (state.failureCount >= 5) {
      return [
        emit('CIRCUIT_OPENED', {}),
        pause(),
      ]
    }
    return [retry({ maxAttempts: 1 })]
  },
}
```

### Dead Letter Queue

After max retries, failed workflows are moved to the dead letter queue automatically.

## Idempotency

Reactors should be idempotent when possible:

```ts
const reactors = {
  ORDER_PLACED: async (event, state) => {
    // Use idempotency key
    const idempotencyKey = makeIdempotencyKey(event.id)
    
    const response = await fetch('https://api.stripe.com/charges', {
      method: 'POST',
      headers: { 'Idempotency-Key': idempotencyKey },
      body: JSON.stringify({ amount: state.total }),
    })
    
    return [emit('PAYMENT_CHARGED', { chargeId: response.json().id })]
  },
}
```

## Testing Reactors

Use `createTestHarness()` to test reactors:

```ts
import { describe, it, expect } from 'vitest'
import { createTestHarness } from '@eventflow/testing'

describe('Order Reactors', () => {
  it('should request payment when order placed', async () => {
    const harness = createTestHarness(orderWorkflow)
    
    await harness
      .given([])
      .when({ type: 'ORDER_PLACED', payload: { orderId: 'ORD-123' } })
    
    const effects = harness.effects
    expect(effects).toHaveLength(2)
    expect(effects[0].type).toBe('emit')
    expect(effects[0].eventType).toBe('PAYMENT_REQUESTED')
    expect(effects[1].type).toBe('schedule')
  })
})
```

## Advanced Patterns

### State Machine Guards

```ts
const reactors = {
  PAYMENT_RECEIVED: (event, state) => {
    // Guard: only allow if status is pending
    if (state.status !== 'pending') {
      return [log('warn', 'Ignoring payment in invalid state')]
    }
    return [emit('ORDER_FULFILLED', {})]
  },
}
```

### Aggregation

```ts
const reactors = {
  WORKER_COMPLETED: (event, state) => {
    const completed = Object.values(state.workers).filter(w => w.status === 'completed')
    
    if (completed.length === state.totalWorkers) {
      const results = completed.map(w => w.result)
      return [emit('ALL_WORKERS_COMPLETED', { results })]
    }
    
    return []
  },
}
```

### Saga Compensation

```ts
const reactors = {
  ORDER_PLACED: () => [
    action('payment-service', { type: 'RESERVE_PAYMENT', payload: {} }),
    action('inventory-service', { type: 'RESERVE_INVENTORY', payload: {} }),
  ],
  
  PAYMENT_FAILED: () => [
    action('inventory-service', { type: 'RELEASE_INVENTORY', payload: {} }),
    emit('ORDER_CANCELLED', { reason: 'Payment failed' }),
  ],
}
```

## Best Practices

1. **Return effect arrays** — Even for single effects: `[emit(...)]`
2. **Handle replay** — Check `event.metadata.isReplay` for side effects
3. **Use idempotency keys** — For external API calls
4. **Log errors** — Use `log()` effect for observability
5. **Retry transient failures** — Use `retry()` with backoff
6. **Test with harness** — Verify effects without infrastructure
7. **Keep async reactors simple** — Complex logic should be in separate services

## Next Steps

- [Effects](/guide/effects) — Deep dive into all effect types
- [Testing](/guide/testing) — Test reactors comprehensively
- [Workers](/guide/workers) — How workers interpret effects
