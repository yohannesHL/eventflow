# @eventflow/events

> Event schema registry, validation, and versioning for EventFlow

## Installation

```bash
pnpm add @eventflow/events
```

## Overview

`@eventflow/events` provides tools for managing event schemas across workflow versions. It ensures type-safe event payloads, validates incoming events, and handles schema evolution through upcasters.

## Key Concepts

### Schema Registry

A centralized registry of event types and their validation schemas. Each entry maps an event type to a Zod schema and version.

### Validation

Runtime validation of event payloads against registered schemas. Throws `ValidationError` on mismatch.

### Upcasters

Functions that migrate old event versions to new schemas when replaying historical events. Enables backward-compatible schema changes.

## API Reference

### `defineEvents(entries)`

Create a type-safe event schema registry.

```typescript
import { defineEvents } from '@eventflow/events'
import { z } from 'zod'

const registry = defineEvents({
  USER_REGISTERED: { 
    version: 1, 
    schema: z.object({ 
      email: z.string().email(),
      name: z.string() 
    }) 
  },
  USER_UPDATED: { 
    version: 2, 
    schema: z.object({ 
      userId: z.string().uuid(),
      changes: z.record(z.unknown()) 
    }) 
  },
  USER_DELETED: { 
    version: 1, 
    schema: z.object({ userId: z.string().uuid() }) 
  },
})
```

**Parameters:**
- `entries` (Record<string, EventSchemaEntry>): Map of event type to schema + version

**Returns:** `EventSchemaRegistry` object

### `validateEventPayload(registry, event)`

Validate an event payload against the registry.

```typescript
import { validateEventPayload } from '@eventflow/events'

try {
  validateEventPayload(registry, {
    type: 'USER_REGISTERED',
    payload: { email: 'user@example.com', name: 'Alice' }
  })
  console.log('Valid!')
} catch (err) {
  console.error('Validation failed:', err.message)
}
```

**Parameters:**
- `registry` (EventSchemaRegistry): The schema registry
- `event` (object): Event with `type` and `payload`

**Returns:** `void` (throws on validation failure)

**Throws:** `ValidationError` if schema not found or payload invalid

### `createUpcasterPipeline(upcasters)`

Build a pipeline to upgrade old events to current schemas.

```typescript
import { createUpcasterPipeline } from '@eventflow/events'

const pipeline = createUpcasterPipeline([
  {
    eventType: 'USER_REGISTERED',
    fromVersion: 1,
    toVersion: 2,
    upcast: (event) => ({
      ...event,
      payload: {
        ...event.payload,
        role: 'user', // New field with default
      },
      version: 2,
    }),
  },
  {
    eventType: 'USER_UPDATED',
    fromVersion: 1,
    toVersion: 2,
    upcast: (event) => ({
      ...event,
      payload: {
        userId: event.payload.id, // Rename field
        changes: event.payload.data,
      },
      version: 2,
    }),
  },
])

const upgraded = pipeline.upcast({
  type: 'USER_REGISTERED',
  version: 1,
  payload: { email: 'user@example.com', name: 'Alice' }
})
// Result: version 2 event with `role: 'user'` added
```

**Parameters:**
- `upcasters` (UpcasterDefinition[]): Array of version migration functions

**Returns:** `UpcasterPipeline` with `upcast(event)` method

### `isNewerVersion(a, b)`

Compare semantic versions.

```typescript
import { isNewerVersion } from '@eventflow/events'

isNewerVersion('2.1.0', '2.0.5') // true
isNewerVersion('1.9.0', '2.0.0') // false
```

**Parameters:**
- `a` (string): First version string (semver)
- `b` (string): Second version string (semver)

**Returns:** `boolean` — true if `a` is newer than `b`

### `assertVersionSequence(versions)`

Validate that versions are in ascending order.

```typescript
import { assertVersionSequence } from '@eventflow/events'

assertVersionSequence(['1.0.0', '1.1.0', '2.0.0']) // OK
assertVersionSequence(['1.0.0', '3.0.0', '2.0.0']) // Throws error
```

**Parameters:**
- `versions` (string[]): Array of version strings

**Returns:** `void` (throws if not in sequence)

## Usage Example

### Basic Schema Registry

```typescript
import { defineEvents, validateEventPayload } from '@eventflow/events'
import { z } from 'zod'

// Define schemas
const OrderEvents = defineEvents({
  ORDER_PLACED: {
    version: 1,
    schema: z.object({
      orderId: z.string(),
      items: z.array(z.object({
        sku: z.string(),
        quantity: z.number().int().positive(),
      })),
      total: z.number().positive(),
    }),
  },
  ORDER_CANCELLED: {
    version: 1,
    schema: z.object({
      orderId: z.string(),
      reason: z.string(),
    }),
  },
})

// Validate events
const event = {
  type: 'ORDER_PLACED',
  payload: {
    orderId: 'ord-123',
    items: [{ sku: 'WIDGET-A', quantity: 2 }],
    total: 49.99,
  },
}

validateEventPayload(OrderEvents, event) // OK

// Invalid event
const badEvent = {
  type: 'ORDER_PLACED',
  payload: { orderId: 'ord-123' }, // Missing `items` and `total`
}

validateEventPayload(OrderEvents, badEvent) // Throws ValidationError
```

### Schema Evolution with Upcasters

```typescript
import { defineEvents, createUpcasterPipeline } from '@eventflow/events'
import { z } from 'zod'

// Version 1 schema
const EventsV1 = defineEvents({
  PROFILE_UPDATED: {
    version: 1,
    schema: z.object({
      userId: z.string(),
      name: z.string(),
    }),
  },
})

// Version 2 adds `updatedAt` field
const EventsV2 = defineEvents({
  PROFILE_UPDATED: {
    version: 2,
    schema: z.object({
      userId: z.string(),
      name: z.string(),
      updatedAt: z.string().datetime(),
    }),
  },
})

// Upcaster to migrate v1 → v2
const pipeline = createUpcasterPipeline([
  {
    eventType: 'PROFILE_UPDATED',
    fromVersion: 1,
    toVersion: 2,
    upcast: (event) => ({
      ...event,
      payload: {
        ...event.payload,
        updatedAt: new Date().toISOString(), // Add missing field
      },
      version: 2,
    }),
  },
])

// Replay old event
const oldEvent = {
  type: 'PROFILE_UPDATED',
  version: 1,
  payload: { userId: 'u-123', name: 'Alice' },
}

const newEvent = pipeline.upcast(oldEvent)
console.log(newEvent.version) // 2
console.log(newEvent.payload.updatedAt) // '2024-01-15T12:00:00Z'
```

## TypeScript Support

All types are fully exported:

```typescript
import type {
  EventSchemaEntry,
  EventSchemaRegistry,
  UpcasterDefinition,
  UpcastableEvent,
  UpcasterPipeline,
} from '@eventflow/events'
```

---

**Part of [EventFlow](../../README.md)** — Event-sourced workflow orchestration on PostgreSQL
