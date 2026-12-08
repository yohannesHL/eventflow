# Testing Workflows

EventFlow provides first-class testing support with an in-memory harness.

## Test Harness

The test harness simulates workflow execution without infrastructure:

```ts
import { describe, it, expect } from 'vitest'
import { createTestHarness } from '@eventflow/testing'
import { orderWorkflow } from './workflow.js'

describe('Order Workflow', () => {
  it('should process order to completion', async () => {
    const harness = createTestHarness(orderWorkflow)
    
    // Given: No prior events
    // When: Order placed
    await harness
      .given([])
      .when({ type: 'ORDER_PLACED', payload: { orderId: 'ORD-123', total: 99.99 } })
    
    // Then: State updated
    expect(harness.state.status).toBe('pending')
    expect(harness.state.orderId).toBe('ORD-123')
    
    // And: Effects emitted
    const effects = harness.effects
    expect(effects).toHaveLength(2)
    expect(effects[0].type).toBe('emit')
    expect(effects[0].eventType).toBe('PAYMENT_REQUESTED')
  })
})
```

## Given/When/Then Pattern

```ts
const harness = createTestHarness(myWorkflow)

await harness
  .given([
    { type: 'EVENT_A', payload: { value: 1 } },
    { type: 'EVENT_B', payload: { value: 2 } },
  ])
  .when({ type: 'EVENT_C', payload: { value: 3 } })

expect(harness.state).toMatchObject({ count: 3 })
```

- **Given** — Prior events (history)
- **When** — New event to process
- **Then** — Assert state and effects

## Inspecting Effects

```ts
import { getEffects } from '@eventflow/testing'

const harness = createTestHarness(myWorkflow)
await harness.given([]).when({ type: 'ORDER_PLACED', payload: {} })

const effects = getEffects(harness)

// Assert specific effects
expect(effects[0]).toMatchObject({
  type: 'emit',
  eventType: 'PAYMENT_REQUESTED',
  payload: { amount: 99.99 },
})

expect(effects[1]).toMatchObject({
  type: 'schedule',
  eventType: 'PAYMENT_TIMEOUT',
  delay: '15m',
})
```

## Testing Reducers

Reducers are pure functions — test them directly:

```ts
describe('Order Reducer', () => {
  it('should update status on payment received', () => {
    const initialState = { status: 'pending', paymentId: null }
    const event = { type: 'PAYMENT_RECEIVED', payload: { paymentId: 'PAY-123' } }
    
    const nextState = reducer(initialState, event)
    
    expect(nextState.status).toBe('paid')
    expect(nextState.paymentId).toBe('PAY-123')
  })
})
```

## Testing Reactors

Test reactors with the harness:

```ts
describe('Order Reactors', () => {
  it('should emit order shipped when payment received', async () => {
    const harness = createTestHarness(orderWorkflow)
    
    await harness
      .given([
        { type: 'ORDER_PLACED', payload: { orderId: 'ORD-123' } },
      ])
      .when({ type: 'PAYMENT_RECEIVED', payload: { paymentId: 'PAY-456' } })
    
    const effects = harness.effects
    const shipEffect = effects.find(e => e.type === 'emit' && e.eventType === 'ORDER_SHIPPED')
    
    expect(shipEffect).toBeDefined()
    expect(shipEffect.payload.trackingNumber).toMatch(/^TRK-/)
  })
})
```

## Time Travel

Replay specific sequences:

```ts
import { timeTravel } from '@eventflow/testing'

const events = [
  { type: 'ORDER_PLACED', payload: { orderId: 'ORD-1' } },
  { type: 'PAYMENT_RECEIVED', payload: { paymentId: 'PAY-1' } },
  { type: 'ORDER_SHIPPED', payload: { trackingNumber: 'TRK-1' } },
]

const result = timeTravel(myWorkflow, events)

expect(result.state.status).toBe('shipped')
expect(result.events).toHaveLength(3)
```

## Replay Verification

Verify that replaying events produces consistent state:

```ts
import { verifyReplay } from '@eventflow/testing'

const events = [
  { type: 'EVENT_A', payload: {} },
  { type: 'EVENT_B', payload: {} },
]

// Replays events twice and compares final state
verifyReplay(myWorkflow, events)  // Throws if non-deterministic
```

## In-Memory Store

For integration tests, use the in-memory store:

```ts
import { createInMemoryStore } from '@eventflow/testing'
import { createClient } from '@eventflow/client'

describe('Order Integration', () => {
  it('should dispatch and query workflow', async () => {
    const store = createInMemoryStore()
    const client = createClient({ store })
    
    const workflowId = await client.dispatch({
      workflowName: 'order-workflow',
      action: { type: 'ORDER_PLACED', payload: { orderId: 'ORD-123' } },
      tenantId: 'test-tenant',
    })
    
    const state = await client.getState(workflowId)
    expect(state.status).toBe('pending')
    
    await client.sendSignal({
      workflowId,
      signal: { type: 'PAYMENT_RECEIVED', payload: { paymentId: 'PAY-456' } },
    })
    
    const updatedState = await client.getState(workflowId)
    expect(updatedState.status).toBe('paid')
  })
})
```

## Testing Async Reactors

Mock external calls:

```ts
import { vi } from 'vitest'

describe('Order Reactors with External API', () => {
  it('should call payment API', async () => {
    const mockFetch = vi.fn().mockResolvedValue({
      json: async () => ({ chargeId: 'CHG-123' }),
    })
    global.fetch = mockFetch
    
    const harness = createTestHarness(orderWorkflow)
    await harness.when({ type: 'PAYMENT_RECEIVED', payload: {} })
    
    expect(mockFetch).toHaveBeenCalledWith(
      'https://api.stripe.com/charges',
      expect.any(Object)
    )
  })
})
```

## Testing Signals

```ts
describe('Signal Handling', () => {
  it('should wait for human approval', async () => {
    const harness = createTestHarness(orderWorkflow)
    
    await harness
      .given([{ type: 'VALIDATION_COMPLETED', payload: {} }])
      .when({ type: 'signal:HUMAN_APPROVED', payload: { approvedBy: 'alice' } })
    
    expect(harness.state.status).toBe('approved')
  })
})
```

## Snapshot Testing

Use snapshot testing for complex state:

```ts
it('should produce expected state', async () => {
  const harness = createTestHarness(myWorkflow)
  await harness.given([]).when({ type: 'EVENT', payload: {} })
  
  expect(harness.state).toMatchSnapshot()
})
```

## Best Practices

1. **Test reducers in isolation** — They're pure, so testing is easy
2. **Use given/when/then** — Clear test structure
3. **Assert effects** — Verify side effects are correct
4. **Verify replay** — Catch non-deterministic bugs
5. **Mock external calls** — Use `vi.fn()` for APIs
6. **Test signals** — Ensure signal handling works
7. **Use in-memory store** — Fast integration tests

## Next Steps

- [Observability](/guide/observability) — Debug workflows
- [Deployment](/guide/deployment) — Production testing
