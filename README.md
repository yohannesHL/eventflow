# EventFlow

> Lightweight event-sourced workflow orchestration on PostgreSQL

[![License: MIT](https://img.shields.io/badge/License-MIT-blue.svg)](LICENSE)

EventFlow is a TypeScript-first workflow engine built on append-only event sourcing. It provides durable workflow orchestration, deterministic state management, and replayability — backed by PostgreSQL as the single source of truth.

> This project is in active development and is currently in alpha. Its APIs may change significantly, and it is not yet ready for production use.

## Why EventFlow?

Traditional workflow engines require complex infrastructure — Kafka, Temporal, RabbitMQ. EventFlow gives you durable, event-sourced workflows with **just PostgreSQL**.


## Features

- **Event Sourcing** — All workflow changes are append-only events
- **Deterministic State** — State is always derived by replaying events through a reducer
- **Durable Execution** — Workflows survive crashes and restarts
- **Typed Effects** — Side effects are declarative descriptors, not inline code
- **AI-Agent Friendly** — Designed for autonomous agent orchestration
- **CQRS Projections** — Build read models from the global event stream
- **Human-in-the-Loop** — Signal-based approvals and webhooks
- **Multi-Tenant** — `tenant_id` on every table from day one
- **Test-First** — In-memory store, test harness, replay verification

## Quick Start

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
      if (state.items.length >= 3) return [emit('COMPLETED', {})]
      return []
    },
  },
})
```

## Packages

| Package | Description |
|---------|-------------|
| `@eventflow/core` | Workflow definitions, types, effect builders |
| `@eventflow/events` | Event schemas, validation, upcasters |
| `@eventflow/runtime` | Replay engine, reactor executor, determinism |
| `@eventflow/postgres` | PostgreSQL event store, migrations, queries |
| `@eventflow/worker` | Daemon with polling, LISTEN/NOTIFY, locking |
| `@eventflow/client` | Developer API: dispatch, query, signal |
| `@eventflow/testing` | Test harness, in-memory store, replay verification |
| `@eventflow/scheduler` | Timer/cron management |
| `@eventflow/projections` | CQRS read models with checkpoints |
| `@eventflow/observability` | Timeline, debug, dry replay, metrics |

## Architecture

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

## Local Development

```bash
# Start PostgreSQL
cd infrastructure/docker && docker compose up -d

# Install dependencies
pnpm install

# Build all packages
pnpm build

# Run tests
pnpm test
```

## Tech Stack

- **TypeScript** — Strict mode, full type safety
- **PostgreSQL** — Sole infrastructure dependency
- **Kysely** — Type-safe SQL query builder
- **Zod** — Schema validation
- **Vitest** — Testing framework
- **Turborepo** — Monorepo build orchestration

## Status

EventFlow is in early development (v0.1). The core architecture is stable but APIs may change.

## License

MIT — see [LICENSE](LICENSE)