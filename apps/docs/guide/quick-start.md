# Quick Start

Get EventFlow running in under 5 minutes.

## Prerequisites

- Node.js 18+ and pnpm (or npm/yarn)
- Docker (for PostgreSQL)
- Basic TypeScript knowledge

## Step 1: Install Dependencies

```bash
pnpm add @eventflow/core @eventflow/events @eventflow/runtime @eventflow/postgres @eventflow/worker @eventflow/client
```

For testing:
```bash
pnpm add -D @eventflow/testing
```

## Step 2: Start PostgreSQL

Use Docker Compose:

```yaml
# docker-compose.yml
version: '3.8'
services:
  postgres:
    image: postgres:16
    environment:
      POSTGRES_DB: eventflow
      POSTGRES_USER: eventflow
      POSTGRES_PASSWORD: eventflow
    ports:
      - "5432:5432"
```

```bash
docker compose up -d
```

## Step 3: Define Your Workflow

Create `workflow.ts`:

```ts
import { createWorkflow, emit, schedule } from '@eventflow/core'
import type { EventEnvelope } from '@eventflow/core'

interface OrderState {
  status: 'pending' | 'paid' | 'shipped' | 'delivered'
  orderId: string | null
  paymentId: string | null
  trackingNumber: string | null
}

const initialState: OrderState = {
  status: 'pending',
  orderId: null,
  paymentId: null,
  trackingNumber: null,
}

const reducer = (state: OrderState, event: EventEnvelope): OrderState => {
  const p = event.payload as Record<string, unknown>
  
  switch (event.type) {
    case 'ORDER_PLACED':
      return { ...state, status: 'pending', orderId: p.orderId as string }
    case 'PAYMENT_RECEIVED':
      return { ...state, status: 'paid', paymentId: p.paymentId as string }
    case 'ORDER_SHIPPED':
      return { ...state, status: 'shipped', trackingNumber: p.trackingNumber as string }
    case 'ORDER_DELIVERED':
      return { ...state, status: 'delivered' }
    default:
      return state
  }
}

export const orderWorkflow = createWorkflow<OrderState>({
  name: 'order-fulfillment',
  version: 1,
  initialState,
  reducer,
  reactors: {
    ORDER_PLACED: () => [
      emit('PAYMENT_REQUESTED', { amount: 99.99, currency: 'USD' }),
      schedule('PAYMENT_TIMEOUT', { delay: '15m' }),
    ],
    PAYMENT_RECEIVED: () => [
      emit('ORDER_SHIPPED', { 
        trackingNumber: `TRK-${Date.now()}`, 
        carrier: 'USPS' 
      }),
    ],
    ORDER_SHIPPED: () => [
      schedule('ORDER_DELIVERED', { delay: '3d' }),
    ],
  },
})
```

## Step 4: Test Without Infrastructure

Create `workflow.test.ts`:

```ts
import { describe, it, expect } from 'vitest'
import { createTestHarness } from '@eventflow/testing'
import { orderWorkflow } from './workflow.js'

describe('Order Workflow', () => {
  it('should process order from placement to delivery', async () => {
    const harness = createTestHarness(orderWorkflow)
    
    // Given: No prior events
    // When: Order placed
    await harness
      .given([])
      .when({ type: 'ORDER_PLACED', payload: { orderId: 'ORD-123' } })
    
    // Then: Payment requested
    expect(harness.state.status).toBe('pending')
    expect(harness.state.orderId).toBe('ORD-123')
    
    const effects = harness.effects
    expect(effects).toHaveLength(2)
    expect(effects[0].type).toBe('emit')
    expect(effects[0].eventType).toBe('PAYMENT_REQUESTED')
    
    // When: Payment received
    await harness.when({ type: 'PAYMENT_RECEIVED', payload: { paymentId: 'PAY-456' } })
    
    // Then: Order shipped
    expect(harness.state.status).toBe('shipped')
    expect(harness.state.trackingNumber).toMatch(/^TRK-/)
  })
})
```

Run tests:
```bash
pnpm test
```

## Step 5: Connect to Postgres

Create `server.ts`:

```ts
import { createDatabase, runMigrations, createPostgresStore } from '@eventflow/postgres'
import { createWorker } from '@eventflow/worker'
import { createClient } from '@eventflow/client'
import { orderWorkflow } from './workflow.js'

const DATABASE_URL = 'postgresql://eventflow:eventflow@localhost:5432/eventflow'

async function main() {
  // 1. Set up database
  const db = createDatabase({ connectionString: DATABASE_URL })
  await runMigrations(db)
  const store = createPostgresStore(db)
  
  // 2. Start worker
  const worker = createWorker({
    store,
    workflows: { [orderWorkflow.name]: orderWorkflow },
    concurrency: 5,
  })
  
  await worker.start()
  console.log('✓ Worker started')
  
  // 3. Create client
  const client = createClient({ store })
  
  // 4. Dispatch an action
  const workflowId = await client.dispatch({
    workflowName: 'order-fulfillment',
    action: { type: 'ORDER_PLACED', payload: { orderId: 'ORD-789' } },
    tenantId: 'tenant-1',
  })
  
  console.log(`✓ Dispatched workflow: ${workflowId}`)
  
  // 5. Query state
  setTimeout(async () => {
    const state = await client.getState(workflowId)
    console.log('Current state:', state)
  }, 1000)
}

main().catch(console.error)
```

Run it:
```bash
tsx server.ts
```

## Step 6: Interact with Your Workflow

```ts
import { createClient } from '@eventflow/client'

const client = createClient({ store })

// Query state
const state = await client.getState(workflowId)
console.log(state.status) // 'pending'

// Send signal
await client.sendSignal({
  workflowId,
  signal: { type: 'PAYMENT_RECEIVED', payload: { paymentId: 'PAY-999' } },
})

// Get events
const events = await client.getEvents(workflowId)
console.log(events.map(e => e.type)) // ['ORDER_PLACED', 'PAYMENT_REQUESTED', ...]

// Subscribe to events
const unsubscribe = await client.subscribe(workflowId, (event) => {
  console.log('New event:', event.type)
})
```

## Environment Variables

Create `.env`:

```env
DATABASE_URL=postgresql://eventflow:eventflow@localhost:5432/eventflow
WORKER_CONCURRENCY=5
WORKER_POLL_INTERVAL=1s
LOG_LEVEL=info
```

## Next Steps

- [Core Concepts](/guide/core-concepts) — Deep dive into events, reducers, reactors
- [Workflows](/guide/workflows) — Advanced workflow patterns
- [Testing](/guide/testing) — Comprehensive testing strategies
- [Deployment](/guide/deployment) — Production setup
