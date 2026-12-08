# Installation

Set up EventFlow in your project.

## Package Manager

EventFlow is a monorepo with 11 packages. Install only what you need.

### Using pnpm (recommended)

```bash
pnpm add @eventflow/core @eventflow/events @eventflow/runtime @eventflow/postgres @eventflow/worker @eventflow/client
```

### Using npm

```bash
npm install @eventflow/core @eventflow/events @eventflow/runtime @eventflow/postgres @eventflow/worker @eventflow/client
```

### Using yarn

```bash
yarn add @eventflow/core @eventflow/events @eventflow/runtime @eventflow/postgres @eventflow/worker @eventflow/client
```

## Package Overview

| Package | When to Install | Description |
|---------|----------------|-------------|
| `@eventflow/core` | Always | Types, workflow factory, effect builders |
| `@eventflow/events` | Always | Event schemas, validation, upcasters |
| `@eventflow/runtime` | Always | Replay engine, executor, determinism |
| `@eventflow/postgres` | Production | PostgreSQL event store, migrations |
| `@eventflow/worker` | Production | Daemon with polling, LISTEN/NOTIFY, locking |
| `@eventflow/client` | Production | Developer API: dispatch, query, signal |
| `@eventflow/testing` | Development | Test harness, in-memory store, replay verification |
| `@eventflow/scheduler` | Optional | Timer/cron management |
| `@eventflow/projections` | Optional | CQRS read models with checkpoints |
| `@eventflow/observability` | Optional | Timeline, debug, metrics |
| `@eventflow/react-devtools` | Coming v0.3 | React-based dev UI |

## Minimal Setup (Testing Only)

For testing without infrastructure:

```bash
pnpm add @eventflow/core @eventflow/events @eventflow/runtime @eventflow/testing
```

## Full Setup (Production)

For production deployments:

```bash
pnpm add @eventflow/core @eventflow/events @eventflow/runtime @eventflow/postgres @eventflow/worker @eventflow/client @eventflow/scheduler @eventflow/projections @eventflow/observability
```

Development dependencies:

```bash
pnpm add -D @eventflow/testing vitest tsx
```

## PostgreSQL Setup

EventFlow requires PostgreSQL 14+.

### Docker (recommended for local dev)

Create `docker-compose.yml`:

```yaml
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
    volumes:
      - eventflow_data:/var/lib/postgresql/data

volumes:
  eventflow_data:
```

Start:

```bash
docker compose up -d
```

### Cloud Providers

EventFlow works with any PostgreSQL provider:

- **Neon** — `postgresql://user:pass@project.neon.tech/dbname`
- **Supabase** — `postgresql://postgres:pass@db.project.supabase.co:5432/postgres`
- **Railway** — `postgresql://user:pass@region.railway.app:port/dbname`
- **AWS RDS** — `postgresql://user:pass@instance.region.rds.amazonaws.com:5432/dbname`
- **Google Cloud SQL** — `postgresql://user:pass@/dbname?host=/cloudsql/project:region:instance`

### Run Migrations

```ts
import { createDatabase, runMigrations } from '@eventflow/postgres'

const db = createDatabase({ 
  connectionString: process.env.DATABASE_URL 
})

await runMigrations(db)
console.log('✓ Migrations complete')
```

Or use the CLI:

```bash
pnpm tsx -e "import { createDatabase, runMigrations } from '@eventflow/postgres'; const db = createDatabase({ connectionString: process.env.DATABASE_URL }); await runMigrations(db)"
```

## Environment Variables

Create `.env`:

```env
# Database
DATABASE_URL=postgresql://eventflow:eventflow@localhost:5432/eventflow

# Worker
WORKER_CONCURRENCY=5
WORKER_POLL_INTERVAL=1s
WORKER_LOCK_TIMEOUT=30s

# Logging
LOG_LEVEL=info

# Scheduler (optional)
SCHEDULER_ENABLED=true
SCHEDULER_POLL_INTERVAL=10s

# Observability (optional)
OTEL_EXPORTER_OTLP_ENDPOINT=http://localhost:4318
```

Load with `dotenv`:

```bash
pnpm add dotenv
```

```ts
import 'dotenv/config'
```

## TypeScript Configuration

Ensure your `tsconfig.json` includes:

```json
{
  "compilerOptions": {
    "strict": true,
    "esModuleInterop": true,
    "skipLibCheck": true,
    "moduleResolution": "node",
    "resolveJsonModule": true,
    "allowSyntheticDefaultImports": true
  }
}
```

## Monorepo Setup

If using a monorepo (Turborepo, Nx, pnpm workspaces):

```yaml
# pnpm-workspace.yaml
packages:
  - "packages/*"
  - "apps/*"
```

```json
// package.json (root)
{
  "name": "my-monorepo",
  "private": true,
  "workspaces": ["packages/*", "apps/*"]
}
```

Example structure:

```
my-monorepo/
├── apps/
│   ├── api/          # Express API
│   └── worker/       # EventFlow worker
├── packages/
│   ├── workflows/    # Shared workflow definitions
│   └── events/       # Shared event schemas
└── package.json
```

## Verification

Test your setup:

```ts
// test-setup.ts
import { createWorkflow, emit } from '@eventflow/core'
import { createTestHarness } from '@eventflow/testing'

const testWorkflow = createWorkflow({
  name: 'test',
  version: 1,
  initialState: { count: 0 },
  reducer: (state, event) => {
    if (event.type === 'INCREMENTED') return { count: state.count + 1 }
    return state
  },
  reactors: {
    INCREMENTED: () => [emit('LOGGED', {})],
  },
})

const harness = createTestHarness(testWorkflow)
await harness.given([]).when({ type: 'INCREMENTED', payload: {} })

console.log('✓ Setup verified:', harness.state.count === 1)
```

Run:

```bash
tsx test-setup.ts
```

## Next Steps

- [Quick Start](/guide/quick-start) — Build your first workflow
- [Core Concepts](/guide/core-concepts) — Understand the architecture
- [Workflows](/guide/workflows) — Define workflows
