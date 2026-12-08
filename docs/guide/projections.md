# Projections (CQRS)

Projections are read models built from the event stream. They implement the **CQRS** (Command Query Responsibility Segregation) pattern.

## What are Projections?

Workflows store **events** (write model), but querying events is inefficient. Projections transform events into optimized **read models**.

```
Events (Write)           Projections (Read)
─────────────            ──────────────────
ORDER_PLACED     ──┐
PAYMENT_RECEIVED ──┼──>  order_summary
ORDER_SHIPPED    ──┘     ├─ orderId
                         ├─ status
                         ├─ total
                         └─ shippedAt
```

## Creating a Projection

```ts
import { createProjection } from '@eventflow/projections'

const orderSummary = createProjection({
  name: 'order-summary',
  version: 1,
  
  projector: async (event, db) => {
    switch (event.type) {
      case 'ORDER_PLACED':
        await db.insertInto('order_summary')
          .values({
            orderId: event.payload.orderId,
            status: 'pending',
            total: event.payload.total,
            placedAt: event.timestamp,
          })
          .execute()
        break
      
      case 'PAYMENT_RECEIVED':
        await db.updateTable('order_summary')
          .set({ status: 'paid' })
          .where('orderId', '=', event.payload.orderId)
          .execute()
        break
      
      case 'ORDER_SHIPPED':
        await db.updateTable('order_summary')
          .set({ 
            status: 'shipped', 
            shippedAt: event.timestamp 
          })
          .where('orderId', '=', event.payload.orderId)
          .execute()
        break
    }
  },
})
```

## Projection Runner

Run projections in a separate daemon:

```ts
import { createProjectionRunner } from '@eventflow/projections'
import { createPostgresStore } from '@eventflow/postgres'

const store = createPostgresStore(db)

const runner = createProjectionRunner({
  store,
  projection: orderSummary,
  pollInterval: '5s',
})

await runner.start()
console.log('✓ Projection runner started')
```

## Checkpoints

Projections track progress via **checkpoints**:

```sql
CREATE TABLE projection_checkpoints (
  projection_name TEXT PRIMARY KEY,
  last_event_id TEXT NOT NULL,
  last_sequence_number INT NOT NULL,
  updated_at TIMESTAMP NOT NULL
);
```

The runner:
1. Loads the last checkpoint
2. Queries events after that checkpoint
3. Applies each event via the projector
4. Saves a new checkpoint

## Rebuilding Projections

Rebuild from scratch:

```ts
import { rebuildProjection } from '@eventflow/projections'

// Clear existing data
await db.deleteFrom('order_summary').execute()

// Reset checkpoint
await resetCheckpoint(db, 'order-summary')

// Rebuild from all events
await rebuildProjection({
  db,
  store,
  projection: orderSummary,
})

console.log('✓ Projection rebuilt')
```

## Querying Projections

Projections are just SQL tables — query with any tool:

```ts
// Kysely
const orders = await db
  .selectFrom('order_summary')
  .where('status', '=', 'shipped')
  .orderBy('placedAt', 'desc')
  .limit(10)
  .execute()

// Raw SQL
const result = await db.executeQuery(
  sql`SELECT * FROM order_summary WHERE tenant_id = ${tenantId}`
)
```

## Multi-Tenant Projections

Filter by `tenantId`:

```ts
const projector = async (event, db) => {
  if (event.type === 'ORDER_PLACED') {
    await db.insertInto('order_summary')
      .values({
        tenantId: event.tenantId,  // Include tenant
        orderId: event.payload.orderId,
        status: 'pending',
      })
      .execute()
  }
}
```

Query by tenant:

```ts
const orders = await db
  .selectFrom('order_summary')
  .where('tenantId', '=', 'acme-corp')
  .execute()
```

## Projection Patterns

### Aggregation

```ts
const projector = async (event, db) => {
  if (event.type === 'ITEM_ADDED') {
    await db
      .insertInto('cart_summary')
      .values({
        cartId: event.workflowId,
        itemCount: 1,
        total: event.payload.price,
      })
      .onConflict((oc) => oc
        .column('cartId')
        .doUpdateSet({
          itemCount: sql`cart_summary.item_count + 1`,
          total: sql`cart_summary.total + ${event.payload.price}`,
        })
      )
      .execute()
  }
}
```

### Denormalization

```ts
const projector = async (event, db) => {
  if (event.type === 'ORDER_PLACED') {
    // Join user data
    const user = await db
      .selectFrom('users')
      .where('userId', '=', event.payload.userId)
      .selectAll()
      .executeTakeFirst()
    
    await db.insertInto('order_summary')
      .values({
        orderId: event.payload.orderId,
        userId: user.userId,
        userName: user.name,        // Denormalized
        userEmail: user.email,      // Denormalized
      })
      .execute()
  }
}
```

### Time-Series Analytics

```ts
const projector = async (event, db) => {
  if (event.type === 'ORDER_PLACED') {
    await db.insertInto('daily_revenue')
      .values({
        date: sql`DATE(${event.timestamp})`,
        revenue: event.payload.total,
        orderCount: 1,
      })
      .onConflict((oc) => oc
        .column('date')
        .doUpdateSet({
          revenue: sql`daily_revenue.revenue + ${event.payload.total}`,
          orderCount: sql`daily_revenue.order_count + 1`,
        })
      )
      .execute()
  }
}
```

## Best Practices

1. **One projection per concern** — Separate read models for different queries
2. **Idempotent projectors** — Handle duplicate events gracefully
3. **Checkpoint frequently** — Avoid replaying millions of events
4. **Index query columns** — Optimize for your access patterns
5. **Rebuild when schema changes** — Reset and replay
6. **Monitor lag** — Alert if projection falls behind

## Projection vs Workflow State

| | Workflow State | Projection |
|---|---|---|
| **Purpose** | Internal workflow logic | External queries |
| **Storage** | Snapshots table | Custom tables |
| **Access** | Via `getState()` | Direct SQL |
| **Multi-workflow** | Single workflow | Cross-workflow aggregation |
| **Performance** | Replay on demand | Pre-computed |

## Next Steps

- [Scheduling](/guide/scheduling) — Cron-based event scheduling
- [Observability](/guide/observability) — Monitor projections
- [Deployment](/guide/deployment) — Deploy projection runners
