# Introduction

EventFlow is a TypeScript-first workflow engine built on **event sourcing** and backed by PostgreSQL. It provides durable workflow orchestration, deterministic state management, and replayability without requiring Kafka, Temporal, or RabbitMQ.

## What is EventFlow?

EventFlow treats workflows as sequences of events rather than imperative instructions. Every state change is captured as an immutable event, and the current state is always derived by replaying those events through a pure reducer function.

```
Action → Validation → Event(s) → Reducer → State → Reactors → Effects → More Events
```

This architecture enables:
- **Time-travel debugging** — Replay any workflow from its first event
- **Crash recovery** — Workers restart and pick up exactly where they left off
- **Audit trails** — Every state transition is permanently recorded
- **Predictable testing** — Deterministic replay guarantees consistent behavior

## Who is EventFlow for?

EventFlow is designed for:

- **AI Agent Orchestration** — Coordinate multiple autonomous agents, track their progress, and handle long-running research or validation pipelines
- **Business Process Automation** — Model approval workflows, document processing, or multi-step validation with human-in-the-loop checkpoints
- **Async Validation Pipelines** — Run parallel validation tasks, aggregate results, and emit final decisions
- **Experiment Tracking** — Track experiment validation, A/B tests, or feature flags with full audit history

## Core Mental Model

### The Event Loop

Every workflow follows the same pattern:

1. **Action** — External trigger (API call, cron job, signal)
2. **Validation** — Schema validation via Zod
3. **Event(s)** — Immutable facts appended to the event log
4. **Reducer** — Pure function: `(state, event) => newState`
5. **Reactors** — Pattern match on events: `(event, state) => Effect[]`
6. **Effects** — Declarative side-effect descriptors (emit, schedule, log, etc.)
7. **Interpretation** — Worker interprets effects and appends new events
8. **Loop** — Repeat from step 3

### Key Principles

- **Events are facts** — Past tense, immutable: `ITEM_ADDED`, not `ADD_ITEM`
- **Reducers are pure** — No side effects, no async, no randomness
- **Reactors return effects** — Side effects are data, not code
- **State is derived** — Always replayable from events
- **Workflows are durable** — Survive crashes, deployments, and schema changes

## EventFlow vs Alternatives

| Feature | EventFlow | Temporal | BullMQ | Kafka + Flink |
|---------|-----------|----------|--------|---------------|
| **Infrastructure** | Just Postgres | Temporal Server + DB | Redis | Kafka + Flink + DB |
| **Event Sourcing** | Built-in | Manual | No | Manual |
| **State Management** | Automatic (reducer) | Manual checkpoints | No | Manual |
| **Replay** | Native | Manual versioning | No | Manual |
| **Testing** | In-memory harness | Complex mocking | Basic | Complex |
| **Learning Curve** | TypeScript patterns | Temporal concepts | Queue patterns | Distributed systems |
| **Best For** | AI agents, auditable workflows | Saga orchestration | Background jobs | Real-time streaming |

## Architecture Overview

```
┌─────────────────────────────────────────────────┐
│                  Developer API                   │
│              (@eventflow/client)                  │
├─────────┬───────────┬───────────┬───────────────┤
│ dispatch│  signal   │  query    │  subscribe     │
└────┬────┴─────┬─────┴─────┬─────┴───────────────┘
     │          │           │
     ▼          ▼           ▼
┌─────────────────────────────────────────────────┐
│              PostgreSQL Event Store              │
│           (@eventflow/postgres)                   │
│  ┌──────────┐ ┌───────────┐ ┌────────────────┐  │
│  │workflows │ │  events   │ │   snapshots    │  │
│  └──────────┘ └───────────┘ └────────────────┘  │
└─────────────────────┬───────────────────────────┘
                      │ LISTEN/NOTIFY
                      ▼
┌─────────────────────────────────────────────────┐
│               Worker Daemon                      │
│            (@eventflow/worker)                    │
│                                                  │
│  replay events → derive state → run reactors     │
│  → interpret effects → append new events         │
└─────────────────────────────────────────────────┘
```

## Quick Example

Here's a complete workflow in 30 lines:

```ts
import { createWorkflow, emit, schedule } from '@eventflow/core'

const myWorkflow = createWorkflow({
  name: 'my-workflow',
  version: 1,
  initialState: { status: 'pending', items: [] },
  
  reducer: (state, event) => {
    switch (event.type) {
      case 'ITEM_ADDED':
        return { ...state, items: [...state.items, event.payload.item] }
      case 'COMPLETED':
        return { ...state, status: 'completed' }
      default:
        return state
    }
  },
  
  reactors: {
    ITEM_ADDED: (event, state) => {
      if (state.items.length >= 3) {
        return [emit('COMPLETED', {})]
      }
      return []
    },
  },
})
```

Test it without any infrastructure:

```ts
import { createTestHarness } from '@eventflow/testing'

const harness = createTestHarness(myWorkflow)
await harness.given([]).when({ type: 'ITEM_ADDED', payload: { item: 'A' } })
expect(harness.state.items).toEqual(['A'])
```

## Next Steps

- [Quick Start](/guide/quick-start) — Build and test your first workflow
- [Core Concepts](/guide/core-concepts) — Understand events, reducers, and reactors
- [Installation](/guide/installation) — Set up your development environment
