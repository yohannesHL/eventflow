# Effects

Effects are declarative descriptors of side effects. Reactors return effects, and the worker interprets them.

## Overview

EventFlow has 8 effect types:

| Effect | Description | Example |
|--------|-------------|---------|
| `emit` | Emit a new event | `emit('ORDER_SHIPPED', {})` |
| `schedule` | Schedule a delayed event | `schedule('TIMEOUT', { delay: '15m' })` |
| `retry` | Retry on failure | `retry({ maxAttempts: 3 })` |
| `action` | Dispatch to another workflow | `action('invoice', { type: 'CREATE' })` |
| `signal.wait` | Pause until signal | `signal.wait('APPROVED', { timeout: '24h' })` |
| `pause` | Pause workflow | `pause()` |
| `log` | Log message | `log('info', 'Processing')` |
| `noop` | Do nothing | `noop()` |

## 1. emit()

Emit a new event immediately.

```ts
import { emit } from '@eventflow/core'

const reactors = {
  ORDER_PLACED: (event, state) => [
    emit('PAYMENT_REQUESTED', { amount: 99.99, currency: 'USD' }),
  ],
}
```

**Signature:**

```ts
function emit(type: string, payload: unknown, options?: EmitOptions): EmitEffect

interface EmitOptions {
  metadata?: EventMetadata
}
```

**Example with metadata:**

```ts
emit('ORDER_SHIPPED', { trackingNumber: 'TRK-123' }, {
  metadata: {
    correlationId: 'req-456',
    userId: 'user-789',
  },
})
```

## 2. schedule()

Schedule an event to fire in the future.

```ts
import { schedule } from '@eventflow/core'

const reactors = {
  ORDER_PLACED: () => [
    schedule('PAYMENT_TIMEOUT', { delay: '15m' }),
  ],
}
```

**Signature:**

```ts
function schedule(type: string, options: ScheduleOptions): ScheduleEffect

interface ScheduleOptions {
  delay?: string        // e.g., '15m', '1h', '2d'
  cron?: string         // e.g., '0 9 * * *'
  payload?: unknown
  metadata?: EventMetadata
}
```

**Delay formats:**

- `'1s'` — 1 second
- `'5m'` — 5 minutes
- `'2h'` — 2 hours
- `'3d'` — 3 days
- `'1w'` — 1 week

**Cron examples:**

```ts
schedule('DAILY_REPORT', { cron: '0 9 * * *' })          // 9 AM daily
schedule('WEEKLY_SUMMARY', { cron: '0 0 * * 0' })        // Sunday midnight
schedule('MONTHLY_INVOICE', { cron: '0 0 1 * *' })       // 1st of month
schedule('EVERY_5_MINUTES', { cron: '*/5 * * * *' })     // Every 5 minutes
```

## 3. retry()

Retry the current reactor if it fails.

```ts
import { retry } from '@eventflow/core'

const reactors = {
  API_CALL: async (event, state) => {
    try {
      await fetch('https://api.example.com')
      return [emit('API_SUCCESS', {})]
    } catch {
      return [retry({ maxAttempts: 3, backoff: 'exponential' })]
    }
  },
}
```

**Signature:**

```ts
function retry(options: RetryOptions): RetryEffect

interface RetryOptions {
  maxAttempts?: number          // Default: 3
  backoff?: BackoffStrategy     // 'fixed' | 'exponential' | 'linear'
  baseDelay?: number            // Base delay in ms, default: 1000
}
```

**Backoff strategies:**

- `'fixed'` — Same delay each time
- `'exponential'` — 1s, 2s, 4s, 8s, ...
- `'linear'` — 1s, 2s, 3s, 4s, ...

## 4. action()

Dispatch an action to another workflow (or the same workflow).

```ts
import { action } from '@eventflow/core'

const reactors = {
  ORDER_COMPLETED: (event, state) => [
    action('invoice-workflow', {
      type: 'GENERATE_INVOICE',
      payload: { orderId: state.orderId },
    }),
  ],
}
```

**Signature:**

```ts
function action(workflowName: string, action: ActionPayload): ActionEffect

interface ActionPayload {
  type: string
  payload: unknown
  workflowId?: string    // Optional: target specific instance
}
```

**Spawning child workflows:**

```ts
const reactors = {
  TASK_SUBMITTED: (event, state) => [
    action('child-workflow', { type: 'START', payload: { taskId: '1' } }),
    action('child-workflow', { type: 'START', payload: { taskId: '2' } }),
    action('child-workflow', { type: 'START', payload: { taskId: '3' } }),
  ],
}
```

## 5. signal.wait()

Pause the workflow until a signal arrives.

```ts
import { signal } from '@eventflow/core'

const reactors = {
  VALIDATION_COMPLETED: (event, state) => [
    emit('HUMAN_REVIEW_REQUESTED', {}),
    signal.wait('HUMAN_APPROVED', { timeout: '24h' }),
  ],
  
  'signal:HUMAN_APPROVED': (event) => [
    emit('ORDER_APPROVED', { approvedBy: event.payload.approvedBy }),
  ],
}
```

**Signature:**

```ts
function signal.wait(signalType: string, options?: SignalWaitOptions): SignalWaitEffect

interface SignalWaitOptions {
  timeout?: string      // e.g., '24h'
}
```

**Handling timeouts:**

```ts
const reactors = {
  VALIDATION_COMPLETED: () => [
    signal.wait('HUMAN_APPROVED', { timeout: '24h' }),
  ],
  
  'signal:HUMAN_APPROVED': () => [
    emit('APPROVED', {}),
  ],
  
  'signal:timeout:HUMAN_APPROVED': () => [
    emit('TIMEOUT', { reason: 'No response within 24h' }),
  ],
}
```

## 6. pause()

Pause the workflow until manually resumed via `client.resumeWorkflow()`.

```ts
import { pause } from '@eventflow/core'

const reactors = {
  CIRCUIT_OPENED: () => [
    log('error', 'Circuit breaker opened, pausing workflow'),
    pause(),
  ],
}
```

**Resume manually:**

```ts
import { createClient } from '@eventflow/client'

const client = createClient({ store })
await client.resumeWorkflow(workflowId)
```

## 7. log()

Log a message for observability.

```ts
import { log } from '@eventflow/core'

const reactors = {
  ORDER_PLACED: (event, state) => [
    log('info', `Order ${state.orderId} placed`),
    emit('PAYMENT_REQUESTED', {}),
  ],
  
  API_CALL_FAILED: (event, state) => [
    log('error', `API call failed: ${event.payload.error}`),
    retry({ maxAttempts: 3 }),
  ],
}
```

**Signature:**

```ts
function log(level: LogLevel, message: string): LogEffect

type LogLevel = 'debug' | 'info' | 'warn' | 'error'
```

**Structured logging:**

```ts
log('info', JSON.stringify({ 
  event: 'order_placed', 
  orderId: state.orderId, 
  total: state.total 
}))
```

## 8. noop()

Explicitly do nothing (useful for testing or placeholder logic).

```ts
import { noop } from '@eventflow/core'

const reactors = {
  DEPRECATED_EVENT: () => [
    noop(),  // Acknowledge but do nothing
  ],
}
```

## Effect Interpretation

The worker interprets effects in sequence:

```
1. Reactor runs → Returns effects
2. Worker interprets each effect:
   - emit → Append event to store
   - schedule → Insert into scheduler
   - retry → Re-execute reactor
   - action → Dispatch to target workflow
   - signal.wait → Wait for signal event
   - pause → Mark workflow as paused
   - log → Write to log output
   - noop → Do nothing
3. New events trigger next iteration
```

## Combining Effects

Reactors can return multiple effects:

```ts
const reactors = {
  ORDER_PLACED: (event, state) => [
    emit('PAYMENT_REQUESTED', { amount: state.total }),
    schedule('PAYMENT_TIMEOUT', { delay: '15m' }),
    log('info', `Order ${state.orderId} placed`),
    action('notification-workflow', { 
      type: 'SEND_EMAIL', 
      payload: { to: state.email } 
    }),
  ],
}
```

Effects are interpreted **in order**.

## Conditional Effects

```ts
const reactors = {
  VALIDATION_COMPLETED: (event, state) => {
    if (state.score >= 80) {
      return [
        emit('AUTO_APPROVED', {}),
        log('info', 'Auto-approved with high score'),
      ]
    } else if (state.score >= 50) {
      return [
        emit('MANUAL_REVIEW_REQUESTED', {}),
        signal.wait('HUMAN_DECISION', { timeout: '48h' }),
      ]
    } else {
      return [
        emit('REJECTED', { reason: 'Score too low' }),
        log('warn', `Rejected: score ${state.score}`),
      ]
    }
  },
}
```

## Effect Builders

All effect builders are pure functions that return effect descriptors:

```ts
// These are just objects:
const emitEffect = emit('EVENT', {})
console.log(emitEffect)
// { type: 'emit', eventType: 'EVENT', payload: {} }

const scheduleEffect = schedule('TIMEOUT', { delay: '1h' })
console.log(scheduleEffect)
// { type: 'schedule', eventType: 'TIMEOUT', delay: '1h' }
```

This makes effects:
- **Serializable** — Can be stored in DB
- **Testable** — Easy to assert in tests
- **Replayable** — Deterministic interpretation

## Testing Effects

Assert effects in tests:

```ts
import { describe, it, expect } from 'vitest'
import { createTestHarness } from '@eventflow/testing'
import { getEffects } from '@eventflow/testing'

describe('Order Effects', () => {
  it('should emit payment request and schedule timeout', async () => {
    const harness = createTestHarness(orderWorkflow)
    
    await harness
      .given([])
      .when({ type: 'ORDER_PLACED', payload: { orderId: 'ORD-123' } })
    
    const effects = getEffects(harness)
    
    expect(effects).toHaveLength(2)
    expect(effects[0]).toMatchObject({
      type: 'emit',
      eventType: 'PAYMENT_REQUESTED',
    })
    expect(effects[1]).toMatchObject({
      type: 'schedule',
      eventType: 'PAYMENT_TIMEOUT',
      delay: '15m',
    })
  })
})
```

## Best Practices

1. **Return arrays** — Even for single effects: `[emit(...)]`
2. **Order matters** — Effects are interpreted sequentially
3. **Log errors** — Use `log('error', ...)` for debugging
4. **Use timeouts** — Prevent workflows from waiting forever
5. **Retry transient failures** — Use exponential backoff
6. **Test effects** — Assert effect descriptors in tests
7. **Keep effects simple** — Complex logic belongs in reactors

## Next Steps

- [Reactors](/guide/reactors) — Pattern-match events and return effects
- [Testing](/guide/testing) — Test effect generation
- [Workers](/guide/workers) — How workers interpret effects
