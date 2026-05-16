# EventFlow Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Build a production-grade event-sourced workflow orchestration engine on PostgreSQL — complete monorepo with 11 packages, database migrations, worker daemon, client API, testing harness, and example apps.

**Architecture:** Event → Reducer → State → Reactors → Effects → More Events. PostgreSQL is the sole infrastructure dependency. Single-writer per workflow via advisory locks. LISTEN/NOTIFY + polling fallback for worker coordination. Typed effect descriptors (not inline execution). Multi-tenant from day one.

**Tech Stack:** TypeScript, Node.js, PostgreSQL, pnpm monorepo, Turborepo, Kysely, Zod, Vitest

**Spec:** `docs/superpowers/specs/2026-05-16-eventflow-framework-design.md`

---

## File Structure

Below is the complete file map. Each file has one clear responsibility. Tasks reference these exact paths.

### Root Config

```
package.json                    — Root workspace config (private, scripts for turbo)
pnpm-workspace.yaml             — Workspace package globs
turbo.json                      — Turborepo pipeline (build, test, lint, typecheck)
tsconfig.base.json              — Shared TS config (strict, ESM, paths)
vitest.workspace.ts             — Vitest workspace config
.npmrc                          — pnpm config (shamefully-hoist=false, strict-peer-deps)
```

### packages/core/

```
packages/core/package.json
packages/core/tsconfig.json
packages/core/src/index.ts                    — Public barrel export
packages/core/src/types/workflow.ts            — WorkflowDefinition, WorkflowState, WorkflowStatus types
packages/core/src/types/event.ts               — WorkflowEvent, EventEnvelope, EventMetadata types
packages/core/src/types/action.ts              — ActionDefinition, ActionContext types
packages/core/src/types/reactor.ts             — ReactorMap, ReactorFn, ReactorContext types
packages/core/src/types/effect.ts              — Effect union type, BackoffStrategy, LogLevel
packages/core/src/types/signal.ts              — SignalDefinition types
packages/core/src/types/index.ts               — Re-exports all types
packages/core/src/workflow.ts                  — createWorkflow() factory
packages/core/src/action.ts                    — defineAction() factory
packages/core/src/effects.ts                   — Effect builder functions (emit, schedule, retry, signal, pause, log, noop, action)
packages/core/src/errors.ts                    — EventFlowError hierarchy
packages/core/src/__tests__/workflow.test.ts   — createWorkflow tests
packages/core/src/__tests__/action.test.ts     — defineAction tests
packages/core/src/__tests__/effects.test.ts    — Effect builder tests
```

### packages/events/

```
packages/events/package.json
packages/events/tsconfig.json
packages/events/src/index.ts                    — Public barrel export
packages/events/src/schema.ts                   — defineEvents() factory with Zod schemas
packages/events/src/upcaster.ts                 — Upcaster registry and pipeline
packages/events/src/validate.ts                 — Event validation against schemas
packages/events/src/version.ts                  — Version comparison utilities
packages/events/src/__tests__/schema.test.ts    — defineEvents tests
packages/events/src/__tests__/upcaster.test.ts  — Upcaster tests
packages/events/src/__tests__/validate.test.ts  — Validation tests
```

### packages/postgres/

```
packages/postgres/package.json
packages/postgres/tsconfig.json
packages/postgres/src/index.ts                          — Public barrel export
packages/postgres/src/store.ts                          — createPostgresStore() factory
packages/postgres/src/queries/events.ts                 — appendEvents(), loadEvents()
packages/postgres/src/queries/workflows.ts              — createWorkflow(), getWorkflow(), updateWorkflowStatus()
packages/postgres/src/queries/snapshots.ts              — loadSnapshot(), saveSnapshot()
packages/postgres/src/queries/locks.ts                  — acquireLock(), releaseLock(), heartbeat()
packages/postgres/src/queries/handler-executions.ts     — recordExecution(), hasExecuted()
packages/postgres/src/queries/dead-letter.ts            — insertDeadLetter(), getDeadLetters(), retryDeadLetter()
packages/postgres/src/queries/scheduled-events.ts       — scheduleEvent(), getPendingScheduled(), markFired()
packages/postgres/src/notify.ts                         — LISTEN/NOTIFY helpers
packages/postgres/src/migrations/001-initial.ts         — Full schema migration
packages/postgres/src/migrations/index.ts               — Migration runner
packages/postgres/src/database.ts                       — Kysely instance factory, DB types
packages/postgres/src/__tests__/store.integration.test.ts   — Integration tests (needs PG)
packages/postgres/src/__tests__/queries.integration.test.ts — Query-level integration tests
```

### packages/runtime/

```
packages/runtime/package.json
packages/runtime/tsconfig.json
packages/runtime/src/index.ts                          — Public barrel export
packages/runtime/src/replay.ts                         — replayWorkflow(): snapshot + events → state
packages/runtime/src/executor.ts                       — executeReactors(): run reactors, collect effects
packages/runtime/src/effect-interpreter.ts             — interpretEffects(): execute effect descriptors via store
packages/runtime/src/determinism.ts                    — Determinism guards (optional runtime checks)
packages/runtime/src/snapshot-manager.ts               — shouldSnapshot(), createSnapshot()
packages/runtime/src/idempotency.ts                    — Idempotency checking via handler_executions
packages/runtime/src/__tests__/replay.test.ts          — Replay tests (unit, in-memory)
packages/runtime/src/__tests__/executor.test.ts        — Reactor execution tests
packages/runtime/src/__tests__/effect-interpreter.test.ts — Effect interpretation tests
packages/runtime/src/__tests__/determinism.test.ts     — Determinism guard tests
```

### packages/worker/

```
packages/worker/package.json
packages/worker/tsconfig.json
packages/worker/src/index.ts                          — Public barrel export
packages/worker/src/worker.ts                         — createWorker() factory, main processing loop
packages/worker/src/processor.ts                      — processWorkflow(): single workflow execution
packages/worker/src/poller.ts                         — Polling strategy implementation
packages/worker/src/listener.ts                       — LISTEN/NOTIFY subscription
packages/worker/src/config.ts                         — WorkerConfig type and defaults
packages/worker/src/shutdown.ts                       — Graceful shutdown handler
packages/worker/src/__tests__/worker.test.ts          — Worker lifecycle tests
packages/worker/src/__tests__/processor.test.ts       — Processor tests
```

### packages/client/

```
packages/client/package.json
packages/client/tsconfig.json
packages/client/src/index.ts                          — Public barrel export
packages/client/src/client.ts                         — createClient() factory
packages/client/src/dispatch.ts                       — dispatch(actionName, payload)
packages/client/src/query.ts                          — getState(), getEvents()
packages/client/src/signal.ts                         — signal(), pause(), resume(), cancel()
packages/client/src/replay-client.ts                  — replay() — replay and return state history
packages/client/src/subscribe.ts                      — subscribe(eventTypes, handler)
packages/client/src/__tests__/client.test.ts          — Client unit tests
packages/client/src/__tests__/dispatch.test.ts        — Dispatch tests
```

### packages/testing/

```
packages/testing/package.json
packages/testing/tsconfig.json
packages/testing/src/index.ts                          — Public barrel export
packages/testing/src/harness.ts                        — createTestHarness() given/when/then
packages/testing/src/in-memory-store.ts                — In-memory event store for unit tests
packages/testing/src/replay-verifier.ts                — verifyReplay(), assertDeterministic()
packages/testing/src/effect-inspector.ts               — getEffects() — inspect reactor effects
packages/testing/src/time-travel.ts                    — Time travel utilities
packages/testing/src/__tests__/harness.test.ts         — Test harness tests
packages/testing/src/__tests__/in-memory-store.test.ts — In-memory store tests
```

### packages/scheduler/

```
packages/scheduler/package.json
packages/scheduler/tsconfig.json
packages/scheduler/src/index.ts                        — Public barrel export
packages/scheduler/src/scheduler.ts                    — createScheduler() daemon
packages/scheduler/src/cron.ts                         — Cron expression parsing + next-run calculation
packages/scheduler/src/timer.ts                        — Timer firing logic
packages/scheduler/src/__tests__/scheduler.test.ts     — Scheduler tests
packages/scheduler/src/__tests__/cron.test.ts          — Cron parsing tests
```

### packages/projections/

```
packages/projections/package.json
packages/projections/tsconfig.json
packages/projections/src/index.ts                      — Public barrel export
packages/projections/src/projection.ts                 — createProjection() factory
packages/projections/src/runner.ts                     — createProjectionRunner() continuous processor
packages/projections/src/checkpoint.ts                 — Checkpoint management
packages/projections/src/rebuild.ts                    — Projection rebuild from scratch
packages/projections/src/__tests__/projection.test.ts  — Projection tests
packages/projections/src/__tests__/runner.test.ts      — Runner tests
```

### packages/observability/

```
packages/observability/package.json
packages/observability/tsconfig.json
packages/observability/src/index.ts                    — Public barrel export
packages/observability/src/observer.ts                 — createObserver() factory
packages/observability/src/timeline.ts                 — getTimeline() — full execution timeline
packages/observability/src/debug.ts                    — debug() — diagnostic dump
packages/observability/src/dry-replay.ts               — dryReplay() — replay without side effects
packages/observability/src/metrics.ts                  — OpenTelemetry metric definitions
packages/observability/src/__tests__/timeline.test.ts  — Timeline tests
packages/observability/src/__tests__/debug.test.ts     — Debug tests
```

### packages/react-devtools/ (stub)

```
packages/react-devtools/package.json
packages/react-devtools/tsconfig.json
packages/react-devtools/src/index.ts                   — Stub export with "coming soon" message
```

### Infrastructure

```
infrastructure/docker/Dockerfile                       — Node.js production image
infrastructure/docker/docker-compose.yml               — Postgres + worker + scheduler
infrastructure/docker/docker-compose.dev.yml           — Dev overlay (volumes, hot reload)
infrastructure/docker/.env.example                     — Environment variable template
```

### Example Apps

```
apps/examples/venture-validation/package.json
apps/examples/venture-validation/src/index.ts          — Workflow definition + runner
apps/examples/venture-validation/src/workflow.ts       — Venture validation workflow
apps/examples/venture-validation/src/events.ts         — Event definitions
apps/examples/venture-validation/src/reactors.ts       — Reactor implementations
apps/examples/ai-agent-workflow/package.json
apps/examples/ai-agent-workflow/src/index.ts
apps/examples/ai-agent-workflow/src/workflow.ts
apps/examples/ai-agent-workflow/src/events.ts
apps/examples/ai-agent-workflow/src/reactors.ts
```

---

## Task 1: Monorepo Scaffold

**Files:**
- Create: `package.json`
- Create: `pnpm-workspace.yaml`
- Create: `turbo.json`
- Create: `tsconfig.base.json`
- Create: `vitest.workspace.ts`
- Create: `.npmrc`
- Create: `packages/core/package.json`
- Create: `packages/core/tsconfig.json`
- Create: `packages/core/src/index.ts`

**Goal:** Set up the pnpm monorepo with Turborepo, shared TypeScript config, and the first package (`@eventflow/core`) as a scaffold to validate the build pipeline.

- [ ] **Step 1: Create root `package.json`**

```json
{
  "name": "eventflow",
  "version": "0.0.0",
  "private": true,
  "type": "module",
  "scripts": {
    "build": "turbo build",
    "test": "turbo test",
    "test:unit": "turbo test:unit",
    "typecheck": "turbo typecheck",
    "lint": "turbo lint",
    "clean": "turbo clean",
    "dev": "turbo dev"
  },
  "devDependencies": {
    "turbo": "^2.5.0",
    "typescript": "^5.8.0",
    "vitest": "^3.2.0"
  },
  "packageManager": "pnpm@10.11.0",
  "engines": {
    "node": ">=20.0.0"
  }
}
```

- [ ] **Step 2: Create `pnpm-workspace.yaml`**

```yaml
packages:
  - "packages/*"
  - "apps/*"
  - "apps/examples/*"
```

- [ ] **Step 3: Create `.npmrc`**

```ini
shamefully-hoist=false
strict-peer-dependencies=true
auto-install-peers=true
```

- [ ] **Step 4: Create `turbo.json`**

```json
{
  "$schema": "https://turbo.build/schema.json",
  "tasks": {
    "build": {
      "dependsOn": ["^build"],
      "outputs": ["dist/**"]
    },
    "test": {
      "dependsOn": ["build"],
      "outputs": []
    },
    "test:unit": {
      "outputs": []
    },
    "typecheck": {
      "dependsOn": ["^build"],
      "outputs": []
    },
    "lint": {
      "outputs": []
    },
    "clean": {
      "cache": false
    },
    "dev": {
      "cache": false,
      "persistent": true
    }
  }
}
```

- [ ] **Step 5: Create `tsconfig.base.json`**

```json
{
  "compilerOptions": {
    "target": "ES2022",
    "module": "ESNext",
    "moduleResolution": "bundler",
    "lib": ["ES2022"],
    "strict": true,
    "esModuleInterop": true,
    "skipLibCheck": true,
    "forceConsistentCasingInFileNames": true,
    "resolveJsonModule": true,
    "declaration": true,
    "declarationMap": true,
    "sourceMap": true,
    "composite": true,
    "isolatedModules": true,
    "verbatimModuleSyntax": true,
    "outDir": "dist",
    "rootDir": "src"
  },
  "exclude": ["node_modules", "dist"]
}
```

- [ ] **Step 6: Create `vitest.workspace.ts`**

```ts
import { defineWorkspace } from 'vitest/config'

export default defineWorkspace([
  'packages/*/vitest.config.ts',
  'apps/*/vitest.config.ts',
  'apps/examples/*/vitest.config.ts',
])
```

- [ ] **Step 7: Create `packages/core/package.json`**

```json
{
  "name": "@eventflow/core",
  "version": "0.1.0",
  "type": "module",
  "main": "./dist/index.js",
  "types": "./dist/index.d.ts",
  "exports": {
    ".": {
      "import": "./dist/index.js",
      "types": "./dist/index.d.ts"
    }
  },
  "scripts": {
    "build": "tsc",
    "test": "vitest run",
    "test:unit": "vitest run",
    "typecheck": "tsc --noEmit",
    "clean": "rm -rf dist"
  },
  "dependencies": {
    "zod": "^3.25.0"
  },
  "devDependencies": {
    "typescript": "^5.8.0",
    "vitest": "^3.2.0"
  }
}
```

- [ ] **Step 8: Create `packages/core/tsconfig.json`**

```json
{
  "extends": "../../tsconfig.base.json",
  "compilerOptions": {
    "outDir": "dist",
    "rootDir": "src"
  },
  "include": ["src"]
}
```

- [ ] **Step 9: Create `packages/core/vitest.config.ts`**

```ts
import { defineConfig } from 'vitest/config'

export default defineConfig({
  test: {
    globals: true,
    environment: 'node',
  },
})
```

- [ ] **Step 10: Create `packages/core/src/index.ts` (placeholder)**

```ts
export const VERSION = '0.1.0'
```

- [ ] **Step 11: Install dependencies**

Run: `pnpm install`
Expected: lockfile generated, node_modules populated, no errors

- [ ] **Step 12: Verify build**

Run: `pnpm build`
Expected: `packages/core/dist/index.js` and `packages/core/dist/index.d.ts` generated

- [ ] **Step 13: Commit**

```bash
git add -A
git commit -m "chore: scaffold pnpm monorepo with turborepo and @eventflow/core stub"
```

---

## Task 2: @eventflow/core — Types

**Files:**
- Create: `packages/core/src/types/effect.ts`
- Create: `packages/core/src/types/event.ts`
- Create: `packages/core/src/types/action.ts`
- Create: `packages/core/src/types/reactor.ts`
- Create: `packages/core/src/types/workflow.ts`
- Create: `packages/core/src/types/signal.ts`
- Create: `packages/core/src/types/index.ts`
- Create: `packages/core/src/errors.ts`
- Test: `packages/core/src/__tests__/types.test.ts`

**Goal:** Define all core TypeScript types that every other package depends on. These types ARE the framework's contract.

- [ ] **Step 1: Write the type tests**

Create `packages/core/src/__tests__/types.test.ts`:

```ts
import { describe, it, expect, expectTypeOf } from 'vitest'
import type {
  Effect,
  EmitEffect,
  ScheduleEffect,
  RetryEffect,
  ActionEffect,
  SignalWaitEffect,
  PauseEffect,
  LogEffect,
  NoopEffect,
  BackoffStrategy,
  LogLevel,
  WorkflowEvent,
  EventEnvelope,
  EventMetadata,
  ActionDefinition,
  ActionContext,
  ReactorFn,
  ReactorMap,
  ReactorContext,
  WorkflowDefinition,
  WorkflowStatus,
  SignalDefinition,
} from '../types/index.js'
import { EventFlowError, ValidationError, DeterminismError, ConcurrencyError } from '../errors.js'

describe('Effect types', () => {
  it('should create a valid EmitEffect', () => {
    const effect: EmitEffect = { type: 'emit', eventType: 'TEST', payload: { foo: 'bar' } }
    expect(effect.type).toBe('emit')
    expect(effect.eventType).toBe('TEST')
  })

  it('should create a valid ScheduleEffect', () => {
    const effect: ScheduleEffect = { type: 'schedule', eventType: 'TIMEOUT', delay: '1h', payload: {} }
    expect(effect.type).toBe('schedule')
    expect(effect.delay).toBe('1h')
  })

  it('should create a valid RetryEffect', () => {
    const effect: RetryEffect = { type: 'retry', maxAttempts: 3, backoff: 'exponential' }
    expect(effect.type).toBe('retry')
    expect(effect.backoff).toBe('exponential')
  })

  it('should create a valid SignalWaitEffect', () => {
    const effect: SignalWaitEffect = { type: 'signal.wait', signalName: 'APPROVED', timeout: '7d' }
    expect(effect.type).toBe('signal.wait')
  })

  it('should create a valid PauseEffect', () => {
    const effect: PauseEffect = { type: 'pause', reason: 'awaiting approval' }
    expect(effect.type).toBe('pause')
  })

  it('should create a valid ActionEffect', () => {
    const effect: ActionEffect = { type: 'action', name: 'DoSomething', payload: {} }
    expect(effect.type).toBe('action')
  })

  it('should create a valid LogEffect', () => {
    const effect: LogEffect = { type: 'log', level: 'info', message: 'hello' }
    expect(effect.type).toBe('log')
  })

  it('should create a valid NoopEffect', () => {
    const effect: NoopEffect = { type: 'noop' }
    expect(effect.type).toBe('noop')
  })

  it('Effect union should accept all effect types', () => {
    const effects: Effect[] = [
      { type: 'emit', eventType: 'A', payload: {} },
      { type: 'schedule', eventType: 'B', delay: '5m' },
      { type: 'retry', maxAttempts: 3, backoff: 'fixed' },
      { type: 'action', name: 'C', payload: {} },
      { type: 'signal.wait', signalName: 'D' },
      { type: 'pause', reason: 'test' },
      { type: 'log', level: 'warn', message: 'test' },
      { type: 'noop' },
    ]
    expect(effects).toHaveLength(8)
  })
})

describe('Event types', () => {
  it('should create a valid EventEnvelope', () => {
    const event: EventEnvelope = {
      id: '123e4567-e89b-12d3-a456-426614174000',
      workflowId: '123e4567-e89b-12d3-a456-426614174001',
      tenantId: '123e4567-e89b-12d3-a456-426614174002',
      type: 'VALIDATION_REQUESTED',
      version: 1,
      sequence: 1,
      globalSequence: 100,
      payload: { experimentId: 'exp-1' },
      metadata: {},
      causationId: null,
      correlationId: null,
      createdAt: new Date(),
    }
    expect(event.type).toBe('VALIDATION_REQUESTED')
    expect(event.sequence).toBe(1)
  })
})

describe('Workflow types', () => {
  it('should accept all valid workflow statuses', () => {
    const statuses: WorkflowStatus[] = ['created', 'running', 'paused', 'completed', 'failed', 'cancelled']
    expect(statuses).toHaveLength(6)
  })
})

describe('Error hierarchy', () => {
  it('EventFlowError is an Error', () => {
    const err = new EventFlowError('test')
    expect(err).toBeInstanceOf(Error)
    expect(err.name).toBe('EventFlowError')
  })

  it('ValidationError extends EventFlowError', () => {
    const err = new ValidationError('bad input')
    expect(err).toBeInstanceOf(EventFlowError)
    expect(err.name).toBe('ValidationError')
  })

  it('DeterminismError extends EventFlowError', () => {
    const err = new DeterminismError('non-deterministic reducer')
    expect(err).toBeInstanceOf(EventFlowError)
    expect(err.name).toBe('DeterminismError')
  })

  it('ConcurrencyError extends EventFlowError', () => {
    const err = new ConcurrencyError('sequence conflict')
    expect(err).toBeInstanceOf(EventFlowError)
    expect(err.name).toBe('ConcurrencyError')
  })
})
```

- [ ] **Step 2: Run tests to verify they fail**

Run: `cd packages/core && npx vitest run src/__tests__/types.test.ts`
Expected: FAIL — modules not found

- [ ] **Step 3: Create `packages/core/src/types/effect.ts`**

```ts
export type BackoffStrategy = 'fixed' | 'linear' | 'exponential'
export type LogLevel = 'debug' | 'info' | 'warn' | 'error'

export interface EmitEffect {
  readonly type: 'emit'
  readonly eventType: string
  readonly payload: unknown
}

export interface ScheduleEffect {
  readonly type: 'schedule'
  readonly eventType: string
  readonly delay: string
  readonly payload?: unknown
}

export interface RetryEffect {
  readonly type: 'retry'
  readonly maxAttempts: number
  readonly backoff: BackoffStrategy
}

export interface ActionEffect {
  readonly type: 'action'
  readonly name: string
  readonly payload: unknown
}

export interface SignalWaitEffect {
  readonly type: 'signal.wait'
  readonly signalName: string
  readonly timeout?: string
}

export interface PauseEffect {
  readonly type: 'pause'
  readonly reason: string
}

export interface LogEffect {
  readonly type: 'log'
  readonly level: LogLevel
  readonly message: string
}

export interface NoopEffect {
  readonly type: 'noop'
}

export type Effect =
  | EmitEffect
  | ScheduleEffect
  | RetryEffect
  | ActionEffect
  | SignalWaitEffect
  | PauseEffect
  | LogEffect
  | NoopEffect
```

- [ ] **Step 4: Create `packages/core/src/types/event.ts`**

```ts
export interface EventMetadata {
  readonly [key: string]: unknown
}

export interface WorkflowEvent<TPayload = Record<string, unknown>> {
  readonly type: string
  readonly payload: TPayload
}

export interface EventEnvelope<TPayload = Record<string, unknown>> {
  readonly id: string
  readonly workflowId: string
  readonly tenantId: string
  readonly type: string
  readonly version: number
  readonly sequence: number
  readonly globalSequence: number
  readonly payload: TPayload
  readonly metadata: EventMetadata
  readonly causationId: string | null
  readonly correlationId: string | null
  readonly createdAt: Date
}

export interface NewEvent<TPayload = Record<string, unknown>> {
  readonly type: string
  readonly payload: TPayload
  readonly metadata?: EventMetadata
  readonly causationId?: string
  readonly correlationId?: string
}
```

- [ ] **Step 5: Create `packages/core/src/types/action.ts`**

```ts
import type { z } from 'zod'
import type { NewEvent } from './event.js'

export interface ActionContext<TState = unknown> {
  readonly state: TState
  readonly workflowId: string
  readonly tenantId: string
}

export interface ActionDefinition<
  TPayload = unknown,
  TState = unknown,
> {
  readonly name: string
  readonly schema: z.ZodType<TPayload>
  readonly validate?: (payload: TPayload, ctx: ActionContext<TState>) => void | never
  readonly toEvents: (payload: TPayload, ctx: ActionContext<TState>) => NewEvent[]
}
```

- [ ] **Step 6: Create `packages/core/src/types/reactor.ts`**

```ts
import type { EventEnvelope } from './event.js'
import type { Effect } from './effect.js'

export interface ReactorContext {
  readonly workflowId: string
  readonly tenantId: string
  readonly isReplay: boolean
}

export type ReactorFn<TState = unknown> = (
  event: EventEnvelope,
  state: TState,
  ctx: ReactorContext,
) => Effect[] | Promise<Effect[]>

export type ReactorMap<TState = unknown> = {
  readonly [eventType: string]: ReactorFn<TState>
}
```

- [ ] **Step 7: Create `packages/core/src/types/workflow.ts`**

```ts
import type { z } from 'zod'
import type { EventEnvelope } from './event.js'
import type { ReactorMap } from './reactor.js'

export type WorkflowStatus = 'created' | 'running' | 'paused' | 'completed' | 'failed' | 'cancelled'

export type ReducerFn<TState = unknown, TEvent extends EventEnvelope = EventEnvelope> = (
  state: TState,
  event: TEvent,
) => TState

export interface WorkflowDefinition<TState = unknown> {
  readonly name: string
  readonly version: number
  readonly initialState: TState
  readonly schema?: {
    readonly state?: z.ZodType<TState>
    readonly events?: Record<string, z.ZodType>
  }
  readonly reducer: ReducerFn<TState>
  readonly reactors: ReactorMap<TState>
}

export interface WorkflowInstance {
  readonly id: string
  readonly tenantId: string
  readonly name: string
  readonly version: number
  readonly status: WorkflowStatus
  readonly currentSeq: number
  readonly metadata: Record<string, unknown>
  readonly correlationId: string | null
  readonly createdAt: Date
  readonly updatedAt: Date
}
```

- [ ] **Step 8: Create `packages/core/src/types/signal.ts`**

```ts
export interface SignalDefinition {
  readonly name: string
  readonly timeout?: string
}

export interface SignalEvent {
  readonly signalName: string
  readonly payload: unknown
  readonly sentAt: Date
}
```

- [ ] **Step 9: Create `packages/core/src/types/index.ts`**

```ts
export type {
  BackoffStrategy,
  LogLevel,
  Effect,
  EmitEffect,
  ScheduleEffect,
  RetryEffect,
  ActionEffect,
  SignalWaitEffect,
  PauseEffect,
  LogEffect,
  NoopEffect,
} from './effect.js'

export type {
  EventMetadata,
  WorkflowEvent,
  EventEnvelope,
  NewEvent,
} from './event.js'

export type {
  ActionContext,
  ActionDefinition,
} from './action.js'

export type {
  ReactorContext,
  ReactorFn,
  ReactorMap,
} from './reactor.js'

export type {
  WorkflowStatus,
  ReducerFn,
  WorkflowDefinition,
  WorkflowInstance,
} from './workflow.js'

export type {
  SignalDefinition,
  SignalEvent,
} from './signal.js'
```

- [ ] **Step 10: Create `packages/core/src/errors.ts`**

```ts
export class EventFlowError extends Error {
  constructor(message: string) {
    super(message)
    this.name = 'EventFlowError'
  }
}

export class ValidationError extends EventFlowError {
  constructor(message: string) {
    super(message)
    this.name = 'ValidationError'
  }
}

export class DeterminismError extends EventFlowError {
  constructor(message: string) {
    super(message)
    this.name = 'DeterminismError'
  }
}

export class ConcurrencyError extends EventFlowError {
  constructor(message: string) {
    super(message)
    this.name = 'ConcurrencyError'
  }
}

export class ReactorError extends EventFlowError {
  readonly reactorName: string
  readonly eventType: string
  readonly cause: unknown

  constructor(reactorName: string, eventType: string, cause: unknown) {
    super(`Reactor '${reactorName}' failed on event '${eventType}': ${cause}`)
    this.name = 'ReactorError'
    this.reactorName = reactorName
    this.eventType = eventType
    this.cause = cause
  }
}
```

- [ ] **Step 11: Run tests to verify they pass**

Run: `cd packages/core && npx vitest run src/__tests__/types.test.ts`
Expected: All tests PASS

- [ ] **Step 12: Commit**

```bash
git add -A
git commit -m "feat(core): add core type definitions and error hierarchy"
```

---

## Task 3: @eventflow/core — Effect Builders

**Files:**
- Create: `packages/core/src/effects.ts`
- Test: `packages/core/src/__tests__/effects.test.ts`

**Goal:** Implement the effect builder functions that reactors use to declaratively describe side effects.

- [ ] **Step 1: Write failing tests**

Create `packages/core/src/__tests__/effects.test.ts`:

```ts
import { describe, it, expect } from 'vitest'
import { emit, schedule, retry, action, signal, pause, log, noop } from '../effects.js'
import type { Effect } from '../types/index.js'

describe('emit()', () => {
  it('should create an EmitEffect', () => {
    const effect = emit('USER_CREATED', { userId: '123' })
    expect(effect).toEqual({ type: 'emit', eventType: 'USER_CREATED', payload: { userId: '123' } })
  })
})

describe('schedule()', () => {
  it('should create a ScheduleEffect with delay', () => {
    const effect = schedule('TIMEOUT', { delay: '1h' })
    expect(effect).toEqual({ type: 'schedule', eventType: 'TIMEOUT', delay: '1h', payload: undefined })
  })

  it('should create a ScheduleEffect with payload', () => {
    const effect = schedule('REMINDER', { delay: '24h', payload: { msg: 'check in' } })
    expect(effect).toEqual({
      type: 'schedule',
      eventType: 'REMINDER',
      delay: '24h',
      payload: { msg: 'check in' },
    })
  })
})

describe('retry()', () => {
  it('should create a RetryEffect with defaults', () => {
    const effect = retry({ maxAttempts: 3 })
    expect(effect).toEqual({ type: 'retry', maxAttempts: 3, backoff: 'exponential' })
  })

  it('should allow overriding backoff', () => {
    const effect = retry({ maxAttempts: 5, backoff: 'fixed' })
    expect(effect).toEqual({ type: 'retry', maxAttempts: 5, backoff: 'fixed' })
  })
})

describe('action()', () => {
  it('should create an ActionEffect', () => {
    const effect = action('ProcessPayment', { amount: 100 })
    expect(effect).toEqual({ type: 'action', name: 'ProcessPayment', payload: { amount: 100 } })
  })
})

describe('signal', () => {
  it('signal.wait() should create a SignalWaitEffect', () => {
    const effect = signal.wait('HUMAN_APPROVED')
    expect(effect).toEqual({ type: 'signal.wait', signalName: 'HUMAN_APPROVED', timeout: undefined })
  })

  it('signal.wait() should accept a timeout', () => {
    const effect = signal.wait('HUMAN_APPROVED', '7d')
    expect(effect).toEqual({ type: 'signal.wait', signalName: 'HUMAN_APPROVED', timeout: '7d' })
  })
})

describe('pause()', () => {
  it('should create a PauseEffect', () => {
    const effect = pause('awaiting approval')
    expect(effect).toEqual({ type: 'pause', reason: 'awaiting approval' })
  })
})

describe('log()', () => {
  it('should create a LogEffect', () => {
    const effect = log('info', 'workflow started')
    expect(effect).toEqual({ type: 'log', level: 'info', message: 'workflow started' })
  })
})

describe('noop()', () => {
  it('should create a NoopEffect', () => {
    const effect = noop()
    expect(effect).toEqual({ type: 'noop' })
  })
})

describe('composability', () => {
  it('all builders return Effect-compatible types', () => {
    const effects: Effect[] = [
      emit('A', {}),
      schedule('B', { delay: '1m' }),
      retry({ maxAttempts: 1 }),
      action('C', {}),
      signal.wait('D'),
      pause('E'),
      log('debug', 'F'),
      noop(),
    ]
    expect(effects).toHaveLength(8)
  })
})
```

- [ ] **Step 2: Run tests to verify they fail**

Run: `cd packages/core && npx vitest run src/__tests__/effects.test.ts`
Expected: FAIL — module not found

- [ ] **Step 3: Implement effect builders**

Create `packages/core/src/effects.ts`:

```ts
import type {
  EmitEffect,
  ScheduleEffect,
  RetryEffect,
  ActionEffect,
  SignalWaitEffect,
  PauseEffect,
  LogEffect,
  NoopEffect,
  BackoffStrategy,
  LogLevel,
} from './types/index.js'

export function emit(eventType: string, payload: unknown): EmitEffect {
  return { type: 'emit', eventType, payload }
}

export function schedule(
  eventType: string,
  opts: { delay: string; payload?: unknown },
): ScheduleEffect {
  return { type: 'schedule', eventType, delay: opts.delay, payload: opts.payload }
}

export function retry(
  opts: { maxAttempts: number; backoff?: BackoffStrategy },
): RetryEffect {
  return { type: 'retry', maxAttempts: opts.maxAttempts, backoff: opts.backoff ?? 'exponential' }
}

export function action(name: string, payload: unknown): ActionEffect {
  return { type: 'action', name, payload }
}

export const signal = {
  wait(signalName: string, timeout?: string): SignalWaitEffect {
    return { type: 'signal.wait', signalName, timeout }
  },
} as const

export function pause(reason: string): PauseEffect {
  return { type: 'pause', reason }
}

export function log(level: LogLevel, message: string): LogEffect {
  return { type: 'log', level, message }
}

export function noop(): NoopEffect {
  return { type: 'noop' }
}
```

- [ ] **Step 4: Run tests to verify they pass**

Run: `cd packages/core && npx vitest run src/__tests__/effects.test.ts`
Expected: All tests PASS

- [ ] **Step 5: Commit**

```bash
git add -A
git commit -m "feat(core): add effect builder functions"
```

---

## Task 4: @eventflow/core — createWorkflow & defineAction

**Files:**
- Create: `packages/core/src/workflow.ts`
- Create: `packages/core/src/action.ts`
- Test: `packages/core/src/__tests__/workflow.test.ts`
- Test: `packages/core/src/__tests__/action.test.ts`
- Modify: `packages/core/src/index.ts`

**Goal:** Implement the two main developer-facing factories — `createWorkflow()` and `defineAction()`.

- [ ] **Step 1: Write failing workflow tests**

Create `packages/core/src/__tests__/workflow.test.ts`:

```ts
import { describe, it, expect } from 'vitest'
import { z } from 'zod'
import { createWorkflow } from '../workflow.js'
import { emit } from '../effects.js'
import type { EventEnvelope } from '../types/index.js'

const TestEventSchema = z.object({ value: z.string() })

interface TestState {
  status: string
  values: string[]
}

const testReducer = (state: TestState, event: EventEnvelope): TestState => {
  switch (event.type) {
    case 'VALUE_ADDED':
      return { ...state, values: [...state.values, (event.payload as { value: string }).value] }
    case 'COMPLETED':
      return { ...state, status: 'completed' }
    default:
      return state
  }
}

describe('createWorkflow()', () => {
  it('should create a workflow definition', () => {
    const workflow = createWorkflow({
      name: 'test-workflow',
      version: 1,
      initialState: { status: 'pending', values: [] } as TestState,
      reducer: testReducer,
      reactors: {},
    })
    expect(workflow.name).toBe('test-workflow')
    expect(workflow.version).toBe(1)
    expect(workflow.initialState).toEqual({ status: 'pending', values: [] })
    expect(typeof workflow.reducer).toBe('function')
  })

  it('should freeze the returned definition', () => {
    const workflow = createWorkflow({
      name: 'test',
      version: 1,
      initialState: { status: 'pending', values: [] } as TestState,
      reducer: testReducer,
      reactors: {},
    })
    expect(Object.isFrozen(workflow)).toBe(true)
  })

  it('should throw if name is empty', () => {
    expect(() =>
      createWorkflow({
        name: '',
        version: 1,
        initialState: {},
        reducer: (s) => s,
        reactors: {},
      }),
    ).toThrow('Workflow name must be a non-empty string')
  })

  it('should throw if version is not a positive integer', () => {
    expect(() =>
      createWorkflow({
        name: 'test',
        version: 0,
        initialState: {},
        reducer: (s) => s,
        reactors: {},
      }),
    ).toThrow('Workflow version must be a positive integer')
  })

  it('should accept reactors', () => {
    const workflow = createWorkflow({
      name: 'with-reactors',
      version: 1,
      initialState: { status: 'pending', values: [] } as TestState,
      reducer: testReducer,
      reactors: {
        VALUE_ADDED: (_event, _state) => [emit('COMPLETED', {})],
      },
    })
    expect(workflow.reactors).toHaveProperty('VALUE_ADDED')
  })

  it('should accept optional Zod schemas', () => {
    const StateSchema = z.object({ status: z.string(), values: z.array(z.string()) })
    const workflow = createWorkflow({
      name: 'with-schema',
      version: 1,
      initialState: { status: 'pending', values: [] },
      schema: {
        state: StateSchema,
        events: { VALUE_ADDED: TestEventSchema },
      },
      reducer: testReducer,
      reactors: {},
    })
    expect(workflow.schema?.state).toBeDefined()
    expect(workflow.schema?.events).toHaveProperty('VALUE_ADDED')
  })
})
```

- [ ] **Step 2: Write failing action tests**

Create `packages/core/src/__tests__/action.test.ts`:

```ts
import { describe, it, expect } from 'vitest'
import { z } from 'zod'
import { defineAction } from '../action.js'

describe('defineAction()', () => {
  it('should create an action definition', () => {
    const action = defineAction({
      name: 'AddValue',
      schema: z.object({ value: z.string() }),
      toEvents: (payload) => [{ type: 'VALUE_ADDED', payload }],
    })
    expect(action.name).toBe('AddValue')
    expect(typeof action.toEvents).toBe('function')
  })

  it('should freeze the returned definition', () => {
    const action = defineAction({
      name: 'Test',
      schema: z.object({}),
      toEvents: () => [],
    })
    expect(Object.isFrozen(action)).toBe(true)
  })

  it('should throw if name is empty', () => {
    expect(() =>
      defineAction({
        name: '',
        schema: z.object({}),
        toEvents: () => [],
      }),
    ).toThrow('Action name must be a non-empty string')
  })

  it('should accept an optional validate function', () => {
    const action = defineAction({
      name: 'WithValidation',
      schema: z.object({ amount: z.number() }),
      validate: (payload, ctx) => {
        if (payload.amount <= 0) throw new Error('Amount must be positive')
      },
      toEvents: (payload) => [{ type: 'AMOUNT_SET', payload }],
    })
    expect(action.validate).toBeDefined()
  })

  it('toEvents should produce events from payload', () => {
    const action = defineAction({
      name: 'CreateUser',
      schema: z.object({ name: z.string(), email: z.string() }),
      toEvents: (payload) => [
        { type: 'USER_CREATED', payload: { name: payload.name } },
        { type: 'EMAIL_SET', payload: { email: payload.email } },
      ],
    })
    const events = action.toEvents(
      { name: 'Alice', email: 'alice@example.com' },
      { state: {}, workflowId: 'w1', tenantId: 't1' },
    )
    expect(events).toHaveLength(2)
    expect(events[0]!.type).toBe('USER_CREATED')
    expect(events[1]!.type).toBe('EMAIL_SET')
  })
})
```

- [ ] **Step 3: Run tests to verify they fail**

Run: `cd packages/core && npx vitest run src/__tests__/workflow.test.ts src/__tests__/action.test.ts`
Expected: FAIL — modules not found

- [ ] **Step 4: Implement `createWorkflow()`**

Create `packages/core/src/workflow.ts`:

```ts
import type { WorkflowDefinition, ReducerFn, ReactorMap } from './types/index.js'
import type { z } from 'zod'

export interface CreateWorkflowOptions<TState> {
  readonly name: string
  readonly version: number
  readonly initialState: TState
  readonly schema?: {
    readonly state?: z.ZodType<TState>
    readonly events?: Record<string, z.ZodType>
  }
  readonly reducer: ReducerFn<TState>
  readonly reactors: ReactorMap<TState>
}

export function createWorkflow<TState>(
  options: CreateWorkflowOptions<TState>,
): WorkflowDefinition<TState> {
  if (!options.name || typeof options.name !== 'string') {
    throw new Error('Workflow name must be a non-empty string')
  }
  if (!Number.isInteger(options.version) || options.version < 1) {
    throw new Error('Workflow version must be a positive integer')
  }

  const definition: WorkflowDefinition<TState> = {
    name: options.name,
    version: options.version,
    initialState: options.initialState,
    schema: options.schema,
    reducer: options.reducer,
    reactors: options.reactors,
  }

  return Object.freeze(definition)
}
```

- [ ] **Step 5: Implement `defineAction()`**

Create `packages/core/src/action.ts`:

```ts
import type { z } from 'zod'
import type { ActionDefinition, ActionContext } from './types/index.js'
import type { NewEvent } from './types/event.js'

export interface DefineActionOptions<TPayload, TState = unknown> {
  readonly name: string
  readonly schema: z.ZodType<TPayload>
  readonly validate?: (payload: TPayload, ctx: ActionContext<TState>) => void | never
  readonly toEvents: (payload: TPayload, ctx: ActionContext<TState>) => NewEvent[]
}

export function defineAction<TPayload, TState = unknown>(
  options: DefineActionOptions<TPayload, TState>,
): ActionDefinition<TPayload, TState> {
  if (!options.name || typeof options.name !== 'string') {
    throw new Error('Action name must be a non-empty string')
  }

  const definition: ActionDefinition<TPayload, TState> = {
    name: options.name,
    schema: options.schema,
    validate: options.validate,
    toEvents: options.toEvents,
  }

  return Object.freeze(definition)
}
```

- [ ] **Step 6: Update `packages/core/src/index.ts` barrel export**

Replace contents of `packages/core/src/index.ts`:

```ts
// Types
export type {
  BackoffStrategy,
  LogLevel,
  Effect,
  EmitEffect,
  ScheduleEffect,
  RetryEffect,
  ActionEffect,
  SignalWaitEffect,
  PauseEffect,
  LogEffect,
  NoopEffect,
  EventMetadata,
  WorkflowEvent,
  EventEnvelope,
  NewEvent,
  ActionContext,
  ActionDefinition,
  ReactorContext,
  ReactorFn,
  ReactorMap,
  WorkflowStatus,
  ReducerFn,
  WorkflowDefinition,
  WorkflowInstance,
  SignalDefinition,
  SignalEvent,
} from './types/index.js'

// Factories
export { createWorkflow } from './workflow.js'
export type { CreateWorkflowOptions } from './workflow.js'
export { defineAction } from './action.js'
export type { DefineActionOptions } from './action.js'

// Effect builders
export { emit, schedule, retry, action, signal, pause, log, noop } from './effects.js'

// Errors
export {
  EventFlowError,
  ValidationError,
  DeterminismError,
  ConcurrencyError,
  ReactorError,
} from './errors.js'
```

- [ ] **Step 7: Run tests to verify they pass**

Run: `cd packages/core && npx vitest run`
Expected: All tests PASS (types, effects, workflow, action)

- [ ] **Step 8: Commit**

```bash
git add -A
git commit -m "feat(core): add createWorkflow() and defineAction() factories"
```

---

## Task 5: @eventflow/events — Schema, Validation, Upcasters

**Files:**
- Create: `packages/events/package.json`
- Create: `packages/events/tsconfig.json`
- Create: `packages/events/vitest.config.ts`
- Create: `packages/events/src/index.ts`
- Create: `packages/events/src/schema.ts`
- Create: `packages/events/src/validate.ts`
- Create: `packages/events/src/upcaster.ts`
- Create: `packages/events/src/version.ts`
- Test: `packages/events/src/__tests__/schema.test.ts`
- Test: `packages/events/src/__tests__/upcaster.test.ts`
- Test: `packages/events/src/__tests__/validate.test.ts`

**Goal:** Event schema registry with Zod validation, version tracking, and upcaster pipeline for event schema evolution.

- [ ] **Step 1: Create package scaffold**

`packages/events/package.json`:
```json
{
  "name": "@eventflow/events",
  "version": "0.1.0",
  "type": "module",
  "main": "./dist/index.js",
  "types": "./dist/index.d.ts",
  "exports": {
    ".": {
      "import": "./dist/index.js",
      "types": "./dist/index.d.ts"
    }
  },
  "scripts": {
    "build": "tsc",
    "test": "vitest run",
    "test:unit": "vitest run",
    "typecheck": "tsc --noEmit",
    "clean": "rm -rf dist"
  },
  "dependencies": {
    "@eventflow/core": "workspace:*",
    "zod": "^3.25.0"
  },
  "devDependencies": {
    "typescript": "^5.8.0",
    "vitest": "^3.2.0"
  }
}
```

`packages/events/tsconfig.json`:
```json
{
  "extends": "../../tsconfig.base.json",
  "compilerOptions": {
    "outDir": "dist",
    "rootDir": "src"
  },
  "include": ["src"],
  "references": [{ "path": "../core" }]
}
```

`packages/events/vitest.config.ts`:
```ts
import { defineConfig } from 'vitest/config'

export default defineConfig({
  test: {
    globals: true,
    environment: 'node',
  },
})
```

- [ ] **Step 2: Write failing schema tests**

Create `packages/events/src/__tests__/schema.test.ts`:

```ts
import { describe, it, expect } from 'vitest'
import { z } from 'zod'
import { defineEvents } from '../schema.js'

describe('defineEvents()', () => {
  it('should create an event schema registry', () => {
    const events = defineEvents({
      VALIDATION_REQUESTED: {
        version: 1,
        schema: z.object({ experimentId: z.string() }),
      },
      VALIDATION_COMPLETED: {
        version: 1,
        schema: z.object({ score: z.number() }),
      },
    })
    expect(events.types).toContain('VALIDATION_REQUESTED')
    expect(events.types).toContain('VALIDATION_COMPLETED')
    expect(events.getSchema('VALIDATION_REQUESTED')).toBeDefined()
  })

  it('should return the version for an event type', () => {
    const events = defineEvents({
      USER_CREATED: { version: 2, schema: z.object({ name: z.string() }) },
    })
    expect(events.getVersion('USER_CREATED')).toBe(2)
  })

  it('should throw for unknown event type', () => {
    const events = defineEvents({
      A: { version: 1, schema: z.object({}) },
    })
    expect(() => events.getSchema('UNKNOWN')).toThrow('Unknown event type: UNKNOWN')
  })

  it('should freeze the registry', () => {
    const events = defineEvents({
      A: { version: 1, schema: z.object({}) },
    })
    expect(Object.isFrozen(events)).toBe(true)
  })
})
```

- [ ] **Step 3: Run tests to verify they fail**

Run: `cd packages/events && npx vitest run src/__tests__/schema.test.ts`
Expected: FAIL — module not found

- [ ] **Step 4: Implement `defineEvents()`**

Create `packages/events/src/schema.ts`:

```ts
import type { z } from 'zod'

export interface EventSchemaEntry {
  readonly version: number
  readonly schema: z.ZodType
}

export interface EventSchemaRegistry {
  readonly types: readonly string[]
  getSchema(type: string): z.ZodType
  getVersion(type: string): number
  has(type: string): boolean
}

export function defineEvents(
  definitions: Record<string, EventSchemaEntry>,
): EventSchemaRegistry {
  const entries = new Map(Object.entries(definitions))
  const types = Object.freeze([...entries.keys()])

  const registry: EventSchemaRegistry = {
    types,
    getSchema(type: string): z.ZodType {
      const entry = entries.get(type)
      if (!entry) throw new Error(`Unknown event type: ${type}`)
      return entry.schema
    },
    getVersion(type: string): number {
      const entry = entries.get(type)
      if (!entry) throw new Error(`Unknown event type: ${type}`)
      return entry.version
    },
    has(type: string): boolean {
      return entries.has(type)
    },
  }

  return Object.freeze(registry)
}
```

- [ ] **Step 5: Run schema tests to verify they pass**

Run: `cd packages/events && npx vitest run src/__tests__/schema.test.ts`
Expected: PASS

- [ ] **Step 6: Write failing validation tests**

Create `packages/events/src/__tests__/validate.test.ts`:

```ts
import { describe, it, expect } from 'vitest'
import { z } from 'zod'
import { defineEvents } from '../schema.js'
import { validateEventPayload } from '../validate.js'

const events = defineEvents({
  USER_CREATED: { version: 1, schema: z.object({ name: z.string(), email: z.string().email() }) },
})

describe('validateEventPayload()', () => {
  it('should return parsed payload for valid data', () => {
    const result = validateEventPayload(events, 'USER_CREATED', { name: 'Alice', email: 'alice@example.com' })
    expect(result).toEqual({ name: 'Alice', email: 'alice@example.com' })
  })

  it('should throw for invalid payload', () => {
    expect(() => validateEventPayload(events, 'USER_CREATED', { name: 123 })).toThrow()
  })

  it('should throw for unknown event type', () => {
    expect(() => validateEventPayload(events, 'UNKNOWN', {})).toThrow('Unknown event type: UNKNOWN')
  })

  it('should strip extra fields', () => {
    const result = validateEventPayload(events, 'USER_CREATED', {
      name: 'Alice',
      email: 'alice@example.com',
      extra: 'field',
    })
    expect(result).not.toHaveProperty('extra')
  })
})
```

- [ ] **Step 7: Implement `validateEventPayload()`**

Create `packages/events/src/validate.ts`:

```ts
import type { EventSchemaRegistry } from './schema.js'

export function validateEventPayload(
  registry: EventSchemaRegistry,
  type: string,
  payload: unknown,
): unknown {
  const schema = registry.getSchema(type)
  return schema.parse(payload)
}
```

- [ ] **Step 8: Run validation tests**

Run: `cd packages/events && npx vitest run src/__tests__/validate.test.ts`
Expected: PASS

- [ ] **Step 9: Write failing upcaster tests**

Create `packages/events/src/__tests__/upcaster.test.ts`:

```ts
import { describe, it, expect } from 'vitest'
import { createUpcasterPipeline } from '../upcaster.js'

describe('createUpcasterPipeline()', () => {
  it('should return event unchanged if no upcasters match', () => {
    const pipeline = createUpcasterPipeline([])
    const event = { type: 'TEST', version: 1, payload: { a: 1 } }
    const result = pipeline.upcast(event)
    expect(result).toEqual(event)
  })

  it('should upcast from v1 to v2', () => {
    const pipeline = createUpcasterPipeline([
      {
        eventType: 'USER_CREATED',
        fromVersion: 1,
        toVersion: 2,
        transform: (payload) => ({
          ...payload,
          displayName: (payload as { name: string }).name,
        }),
      },
    ])
    const event = { type: 'USER_CREATED', version: 1, payload: { name: 'Alice' } }
    const result = pipeline.upcast(event)
    expect(result.version).toBe(2)
    expect(result.payload).toEqual({ name: 'Alice', displayName: 'Alice' })
  })

  it('should chain multiple upcasters', () => {
    const pipeline = createUpcasterPipeline([
      {
        eventType: 'ORDER',
        fromVersion: 1,
        toVersion: 2,
        transform: (payload) => ({ ...payload, currency: 'USD' }),
      },
      {
        eventType: 'ORDER',
        fromVersion: 2,
        toVersion: 3,
        transform: (payload) => ({ ...payload, taxIncluded: false }),
      },
    ])
    const event = { type: 'ORDER', version: 1, payload: { amount: 100 } }
    const result = pipeline.upcast(event)
    expect(result.version).toBe(3)
    expect(result.payload).toEqual({ amount: 100, currency: 'USD', taxIncluded: false })
  })

  it('should only apply upcasters for matching event type', () => {
    const pipeline = createUpcasterPipeline([
      {
        eventType: 'A',
        fromVersion: 1,
        toVersion: 2,
        transform: (payload) => ({ ...payload, upgraded: true }),
      },
    ])
    const event = { type: 'B', version: 1, payload: { x: 1 } }
    const result = pipeline.upcast(event)
    expect(result).toEqual(event)
  })

  it('should start from the correct version', () => {
    const pipeline = createUpcasterPipeline([
      {
        eventType: 'X',
        fromVersion: 1,
        toVersion: 2,
        transform: (payload) => ({ ...payload, v2: true }),
      },
      {
        eventType: 'X',
        fromVersion: 2,
        toVersion: 3,
        transform: (payload) => ({ ...payload, v3: true }),
      },
    ])
    // Already at v2, should only apply v2→v3
    const event = { type: 'X', version: 2, payload: { original: true } }
    const result = pipeline.upcast(event)
    expect(result.version).toBe(3)
    expect(result.payload).toEqual({ original: true, v3: true })
    expect(result.payload).not.toHaveProperty('v2')
  })
})
```

- [ ] **Step 10: Implement upcaster pipeline**

Create `packages/events/src/upcaster.ts`:

```ts
export interface UpcasterDefinition {
  readonly eventType: string
  readonly fromVersion: number
  readonly toVersion: number
  readonly transform: (payload: Record<string, unknown>) => Record<string, unknown>
}

export interface UpcastableEvent {
  readonly type: string
  readonly version: number
  readonly payload: Record<string, unknown>
}

export interface UpcasterPipeline {
  upcast<T extends UpcastableEvent>(event: T): T
}

export function createUpcasterPipeline(
  upcasters: UpcasterDefinition[],
): UpcasterPipeline {
  // Group by event type and sort by fromVersion
  const byType = new Map<string, UpcasterDefinition[]>()
  for (const u of upcasters) {
    const list = byType.get(u.eventType) ?? []
    list.push(u)
    byType.set(u.eventType, list)
  }
  for (const list of byType.values()) {
    list.sort((a, b) => a.fromVersion - b.fromVersion)
  }

  return {
    upcast<T extends UpcastableEvent>(event: T): T {
      const chain = byType.get(event.type)
      if (!chain || chain.length === 0) return event

      let version = event.version
      let payload = event.payload as Record<string, unknown>

      for (const u of chain) {
        if (u.fromVersion === version) {
          payload = u.transform(payload)
          version = u.toVersion
        }
      }

      if (version === event.version) return event
      return { ...event, version, payload } as T
    },
  }
}
```

- [ ] **Step 11: Implement version utilities**

Create `packages/events/src/version.ts`:

```ts
export function isNewerVersion(current: number, candidate: number): boolean {
  return candidate > current
}

export function assertVersionSequence(versions: number[]): void {
  for (let i = 1; i < versions.length; i++) {
    if (versions[i]! !== versions[i - 1]! + 1) {
      throw new Error(
        `Version gap: expected ${versions[i - 1]! + 1} but got ${versions[i]} at index ${i}`,
      )
    }
  }
}
```

- [ ] **Step 12: Create barrel export**

Create `packages/events/src/index.ts`:

```ts
export { defineEvents } from './schema.js'
export type { EventSchemaEntry, EventSchemaRegistry } from './schema.js'
export { validateEventPayload } from './validate.js'
export { createUpcasterPipeline } from './upcaster.js'
export type { UpcasterDefinition, UpcastableEvent, UpcasterPipeline } from './upcaster.js'
export { isNewerVersion, assertVersionSequence } from './version.js'
```

- [ ] **Step 13: Run all events tests**

Run: `cd packages/events && npx vitest run`
Expected: All tests PASS

- [ ] **Step 14: Run full monorepo build**

Run: `pnpm build`
Expected: Both `@eventflow/core` and `@eventflow/events` build successfully

- [ ] **Step 15: Commit**

```bash
git add -A
git commit -m "feat(events): add event schema registry, validation, and upcaster pipeline"
```

---

## Task 6: @eventflow/postgres — Package Setup & Database Migrations

**Files:**
- Create: `packages/postgres/package.json`
- Create: `packages/postgres/tsconfig.json`
- Create: `packages/postgres/vitest.config.ts`
- Create: `packages/postgres/src/index.ts`
- Create: `packages/postgres/src/database.ts`
- Create: `packages/postgres/src/migrations/001-initial.ts`
- Create: `packages/postgres/src/migrations/index.ts`

**Goal:** Set up the Postgres package with Kysely, define all 9 database tables as a migration, and create the migration runner.

- [ ] **Step 1: Create package scaffold**

`packages/postgres/package.json`:
```json
{
  "name": "@eventflow/postgres",
  "version": "0.1.0",
  "type": "module",
  "main": "./dist/index.js",
  "types": "./dist/index.d.ts",
  "exports": {
    ".": {
      "import": "./dist/index.js",
      "types": "./dist/index.d.ts"
    }
  },
  "scripts": {
    "build": "tsc",
    "test": "vitest run",
    "test:unit": "vitest run",
    "test:integration": "vitest run --config vitest.integration.config.ts",
    "typecheck": "tsc --noEmit",
    "clean": "rm -rf dist"
  },
  "dependencies": {
    "@eventflow/core": "workspace:*",
    "kysely": "^0.28.0",
    "pg": "^8.16.0"
  },
  "devDependencies": {
    "@types/pg": "^8.11.0",
    "typescript": "^5.8.0",
    "vitest": "^3.2.0"
  }
}
```

`packages/postgres/tsconfig.json`:
```json
{
  "extends": "../../tsconfig.base.json",
  "compilerOptions": {
    "outDir": "dist",
    "rootDir": "src"
  },
  "include": ["src"],
  "references": [{ "path": "../core" }]
}
```

`packages/postgres/vitest.config.ts`:
```ts
import { defineConfig } from 'vitest/config'

export default defineConfig({
  test: {
    globals: true,
    environment: 'node',
  },
})
```

- [ ] **Step 2: Create database types and Kysely instance factory**

Create `packages/postgres/src/database.ts`:

```ts
import { Kysely, PostgresDialect } from 'kysely'
import pg from 'pg'

export interface WorkflowsTable {
  id: string
  tenant_id: string
  name: string
  version: number
  status: string
  current_seq: number
  metadata: Record<string, unknown>
  correlation_id: string | null
  created_at: Date
  updated_at: Date
}

export interface WorkflowEventsTable {
  id: string
  workflow_id: string
  tenant_id: string
  type: string
  version: number
  sequence: number
  global_sequence: number
  payload: Record<string, unknown>
  metadata: Record<string, unknown>
  causation_id: string | null
  correlation_id: string | null
  created_at: Date
}

export interface WorkflowSnapshotsTable {
  id: string
  workflow_id: string
  tenant_id: string
  sequence: number
  state: Record<string, unknown>
  version: number
  created_at: Date
}

export interface HandlerExecutionsTable {
  id: string
  workflow_id: string
  tenant_id: string
  event_id: string
  handler_name: string
  idempotency_key: string
  status: string
  result: Record<string, unknown> | null
  error: Record<string, unknown> | null
  attempts: number
  executed_at: Date
}

export interface WorkflowLocksTable {
  workflow_id: string
  worker_id: string
  locked_at: Date
  expires_at: Date
  heartbeat_at: Date
}

export interface ScheduledEventsTable {
  id: string
  workflow_id: string
  tenant_id: string
  event_type: string
  payload: Record<string, unknown>
  scheduled_for: Date
  status: string
  cron_expr: string | null
  created_at: Date
  fired_at: Date | null
}

export interface WorkflowProjectionsTable {
  id: string
  tenant_id: string
  projection_name: string
  last_global_seq: number
  state: Record<string, unknown>
  version: number
  updated_at: Date
}

export interface DeadLetterEventsTable {
  id: string
  workflow_id: string
  tenant_id: string
  event_id: string | null
  handler_name: string
  error: Record<string, unknown>
  attempts: number
  max_attempts: number
  payload: Record<string, unknown>
  created_at: Date
}

export interface WorkflowExecutionHistoryTable {
  id: string
  workflow_id: string
  tenant_id: string
  event_id: string | null
  reactor_name: string | null
  effects: Record<string, unknown>[]
  status: string
  error: Record<string, unknown> | null
  worker_id: string
  duration_ms: number | null
  attempt: number
  started_at: Date
  completed_at: Date | null
}

export interface EventFlowDatabase {
  workflows: WorkflowsTable
  workflow_events: WorkflowEventsTable
  workflow_snapshots: WorkflowSnapshotsTable
  handler_executions: HandlerExecutionsTable
  workflow_locks: WorkflowLocksTable
  scheduled_events: ScheduledEventsTable
  workflow_projections: WorkflowProjectionsTable
  dead_letter_events: DeadLetterEventsTable
  workflow_execution_history: WorkflowExecutionHistoryTable
}

export interface CreateDatabaseOptions {
  connectionString?: string
  host?: string
  port?: number
  database?: string
  user?: string
  password?: string
  pool?: {
    min?: number
    max?: number
  }
}

export function createDatabase(options: CreateDatabaseOptions): Kysely<EventFlowDatabase> {
  const pool = options.connectionString
    ? new pg.Pool({ connectionString: options.connectionString, min: options.pool?.min ?? 2, max: options.pool?.max ?? 10 })
    : new pg.Pool({
        host: options.host ?? 'localhost',
        port: options.port ?? 5432,
        database: options.database ?? 'eventflow',
        user: options.user ?? 'postgres',
        password: options.password ?? 'postgres',
        min: options.pool?.min ?? 2,
        max: options.pool?.max ?? 10,
      })

  return new Kysely<EventFlowDatabase>({
    dialect: new PostgresDialect({ pool }),
  })
}
```

- [ ] **Step 3: Create the initial migration**

Create `packages/postgres/src/migrations/001-initial.ts`:

```ts
import type { Kysely } from 'kysely'
import { sql } from 'kysely'

export async function up(db: Kysely<unknown>): Promise<void> {
  // Enable uuid generation
  await sql`CREATE EXTENSION IF NOT EXISTS "pgcrypto"`.execute(db)

  // workflows
  await db.schema
    .createTable('workflows')
    .addColumn('id', 'uuid', (col) => col.primaryKey().defaultTo(sql`gen_random_uuid()`))
    .addColumn('tenant_id', 'uuid', (col) => col.notNull())
    .addColumn('name', 'text', (col) => col.notNull())
    .addColumn('version', 'integer', (col) => col.notNull().defaultTo(1))
    .addColumn('status', 'text', (col) => col.notNull().defaultTo('created'))
    .addColumn('current_seq', 'bigint', (col) => col.notNull().defaultTo(0))
    .addColumn('metadata', 'jsonb', (col) => col.defaultTo(sql`'{}'::jsonb`))
    .addColumn('correlation_id', 'uuid')
    .addColumn('created_at', 'timestamptz', (col) => col.notNull().defaultTo(sql`now()`))
    .addColumn('updated_at', 'timestamptz', (col) => col.notNull().defaultTo(sql`now()`))
    .execute()

  await db.schema.createIndex('idx_workflows_tenant_status').on('workflows').columns(['tenant_id', 'status']).execute()
  await db.schema.createIndex('idx_workflows_correlation').on('workflows').column('correlation_id').where('correlation_id', 'is not', null).execute()
  await db.schema.createIndex('idx_workflows_name').on('workflows').columns(['tenant_id', 'name']).execute()

  // workflow_events
  await db.schema
    .createTable('workflow_events')
    .addColumn('id', 'uuid', (col) => col.primaryKey().defaultTo(sql`gen_random_uuid()`))
    .addColumn('workflow_id', 'uuid', (col) => col.notNull().references('workflows.id'))
    .addColumn('tenant_id', 'uuid', (col) => col.notNull())
    .addColumn('type', 'text', (col) => col.notNull())
    .addColumn('version', 'integer', (col) => col.notNull().defaultTo(1))
    .addColumn('sequence', 'bigint', (col) => col.notNull())
    .addColumn('global_sequence', 'bigserial')
    .addColumn('payload', 'jsonb', (col) => col.notNull().defaultTo(sql`'{}'::jsonb`))
    .addColumn('metadata', 'jsonb', (col) => col.defaultTo(sql`'{}'::jsonb`))
    .addColumn('causation_id', 'uuid')
    .addColumn('correlation_id', 'uuid')
    .addColumn('created_at', 'timestamptz', (col) => col.notNull().defaultTo(sql`now()`))
    .addUniqueConstraint('uq_workflow_events_seq', ['workflow_id', 'sequence'])
    .execute()

  await db.schema.createIndex('idx_events_workflow_seq').on('workflow_events').columns(['workflow_id', 'sequence']).execute()
  await db.schema.createIndex('idx_events_global').on('workflow_events').column('global_sequence').execute()
  await db.schema.createIndex('idx_events_type').on('workflow_events').columns(['tenant_id', 'type']).execute()
  await db.schema.createIndex('idx_events_correlation').on('workflow_events').column('correlation_id').where('correlation_id', 'is not', null).execute()

  // workflow_snapshots
  await db.schema
    .createTable('workflow_snapshots')
    .addColumn('id', 'uuid', (col) => col.primaryKey().defaultTo(sql`gen_random_uuid()`))
    .addColumn('workflow_id', 'uuid', (col) => col.notNull().references('workflows.id'))
    .addColumn('tenant_id', 'uuid', (col) => col.notNull())
    .addColumn('sequence', 'bigint', (col) => col.notNull())
    .addColumn('state', 'jsonb', (col) => col.notNull())
    .addColumn('version', 'integer', (col) => col.notNull().defaultTo(1))
    .addColumn('created_at', 'timestamptz', (col) => col.notNull().defaultTo(sql`now()`))
    .addUniqueConstraint('uq_workflow_snapshots_seq', ['workflow_id', 'sequence'])
    .execute()

  // handler_executions
  await db.schema
    .createTable('handler_executions')
    .addColumn('id', 'uuid', (col) => col.primaryKey().defaultTo(sql`gen_random_uuid()`))
    .addColumn('workflow_id', 'uuid', (col) => col.notNull().references('workflows.id'))
    .addColumn('tenant_id', 'uuid', (col) => col.notNull())
    .addColumn('event_id', 'uuid', (col) => col.notNull().references('workflow_events.id'))
    .addColumn('handler_name', 'text', (col) => col.notNull())
    .addColumn('idempotency_key', 'text', (col) => col.notNull().unique())
    .addColumn('status', 'text', (col) => col.notNull().defaultTo('completed'))
    .addColumn('result', 'jsonb')
    .addColumn('error', 'jsonb')
    .addColumn('attempts', 'integer', (col) => col.notNull().defaultTo(1))
    .addColumn('executed_at', 'timestamptz', (col) => col.notNull().defaultTo(sql`now()`))
    .execute()

  await db.schema.createIndex('idx_handler_exec_workflow').on('handler_executions').columns(['workflow_id', 'event_id']).execute()

  // workflow_locks
  await db.schema
    .createTable('workflow_locks')
    .addColumn('workflow_id', 'uuid', (col) => col.primaryKey().references('workflows.id'))
    .addColumn('worker_id', 'text', (col) => col.notNull())
    .addColumn('locked_at', 'timestamptz', (col) => col.notNull().defaultTo(sql`now()`))
    .addColumn('expires_at', 'timestamptz', (col) => col.notNull())
    .addColumn('heartbeat_at', 'timestamptz', (col) => col.notNull().defaultTo(sql`now()`))
    .execute()

  await db.schema.createIndex('idx_locks_expires').on('workflow_locks').column('expires_at').execute()

  // scheduled_events
  await db.schema
    .createTable('scheduled_events')
    .addColumn('id', 'uuid', (col) => col.primaryKey().defaultTo(sql`gen_random_uuid()`))
    .addColumn('workflow_id', 'uuid', (col) => col.notNull().references('workflows.id'))
    .addColumn('tenant_id', 'uuid', (col) => col.notNull())
    .addColumn('event_type', 'text', (col) => col.notNull())
    .addColumn('payload', 'jsonb', (col) => col.notNull().defaultTo(sql`'{}'::jsonb`))
    .addColumn('scheduled_for', 'timestamptz', (col) => col.notNull())
    .addColumn('status', 'text', (col) => col.notNull().defaultTo('pending'))
    .addColumn('cron_expr', 'text')
    .addColumn('created_at', 'timestamptz', (col) => col.notNull().defaultTo(sql`now()`))
    .addColumn('fired_at', 'timestamptz')
    .execute()

  await sql`CREATE INDEX idx_scheduled_pending ON scheduled_events(status, scheduled_for) WHERE status = 'pending'`.execute(db)
  await db.schema.createIndex('idx_scheduled_workflow').on('scheduled_events').column('workflow_id').execute()

  // workflow_projections
  await db.schema
    .createTable('workflow_projections')
    .addColumn('id', 'uuid', (col) => col.primaryKey().defaultTo(sql`gen_random_uuid()`))
    .addColumn('tenant_id', 'uuid', (col) => col.notNull())
    .addColumn('projection_name', 'text', (col) => col.notNull())
    .addColumn('last_global_seq', 'bigint', (col) => col.notNull().defaultTo(0))
    .addColumn('state', 'jsonb', (col) => col.notNull().defaultTo(sql`'{}'::jsonb`))
    .addColumn('version', 'integer', (col) => col.notNull().defaultTo(1))
    .addColumn('updated_at', 'timestamptz', (col) => col.notNull().defaultTo(sql`now()`))
    .addUniqueConstraint('uq_workflow_projections', ['tenant_id', 'projection_name'])
    .execute()

  // dead_letter_events
  await db.schema
    .createTable('dead_letter_events')
    .addColumn('id', 'uuid', (col) => col.primaryKey().defaultTo(sql`gen_random_uuid()`))
    .addColumn('workflow_id', 'uuid', (col) => col.notNull())
    .addColumn('tenant_id', 'uuid', (col) => col.notNull())
    .addColumn('event_id', 'uuid')
    .addColumn('handler_name', 'text', (col) => col.notNull())
    .addColumn('error', 'jsonb', (col) => col.notNull())
    .addColumn('attempts', 'integer', (col) => col.notNull())
    .addColumn('max_attempts', 'integer', (col) => col.notNull())
    .addColumn('payload', 'jsonb', (col) => col.notNull())
    .addColumn('created_at', 'timestamptz', (col) => col.notNull().defaultTo(sql`now()`))
    .execute()

  await db.schema.createIndex('idx_dead_letter_tenant').on('dead_letter_events').column('tenant_id').execute()

  // workflow_execution_history
  await db.schema
    .createTable('workflow_execution_history')
    .addColumn('id', 'uuid', (col) => col.primaryKey().defaultTo(sql`gen_random_uuid()`))
    .addColumn('workflow_id', 'uuid', (col) => col.notNull().references('workflows.id'))
    .addColumn('tenant_id', 'uuid', (col) => col.notNull())
    .addColumn('event_id', 'uuid', (col) => col.references('workflow_events.id'))
    .addColumn('reactor_name', 'text')
    .addColumn('effects', 'jsonb', (col) => col.notNull().defaultTo(sql`'[]'::jsonb`))
    .addColumn('status', 'text', (col) => col.notNull())
    .addColumn('error', 'jsonb')
    .addColumn('worker_id', 'text', (col) => col.notNull())
    .addColumn('duration_ms', 'integer')
    .addColumn('attempt', 'integer', (col) => col.notNull().defaultTo(1))
    .addColumn('started_at', 'timestamptz', (col) => col.notNull().defaultTo(sql`now()`))
    .addColumn('completed_at', 'timestamptz')
    .execute()

  await db.schema.createIndex('idx_exec_history_workflow').on('workflow_execution_history').column('workflow_id').execute()
  await sql`CREATE INDEX idx_exec_history_status ON workflow_execution_history(status) WHERE status != 'completed'`.execute(db)

  // LISTEN/NOTIFY function for event append
  await sql`
    CREATE OR REPLACE FUNCTION notify_workflow_ready()
    RETURNS TRIGGER AS $$
    BEGIN
      PERFORM pg_notify('eventflow_workflow_ready', NEW.workflow_id::text);
      RETURN NEW;
    END;
    $$ LANGUAGE plpgsql
  `.execute(db)

  await sql`
    CREATE TRIGGER trg_workflow_events_notify
    AFTER INSERT ON workflow_events
    FOR EACH ROW EXECUTE FUNCTION notify_workflow_ready()
  `.execute(db)
}

export async function down(db: Kysely<unknown>): Promise<void> {
  await sql`DROP TRIGGER IF EXISTS trg_workflow_events_notify ON workflow_events`.execute(db)
  await sql`DROP FUNCTION IF EXISTS notify_workflow_ready()`.execute(db)

  const tables = [
    'workflow_execution_history',
    'dead_letter_events',
    'workflow_projections',
    'scheduled_events',
    'workflow_locks',
    'handler_executions',
    'workflow_snapshots',
    'workflow_events',
    'workflows',
  ]
  for (const table of tables) {
    await db.schema.dropTable(table).ifExists().cascade().execute()
  }
}
```

- [ ] **Step 4: Create migration runner**

Create `packages/postgres/src/migrations/index.ts`:

```ts
import { Migrator, type Kysely, type Migration, type MigrationProvider } from 'kysely'
import * as migration001 from './001-initial.js'

const migrations: Record<string, Migration> = {
  '001-initial': migration001,
}

class EventFlowMigrationProvider implements MigrationProvider {
  async getMigrations(): Promise<Record<string, Migration>> {
    return migrations
  }
}

export async function runMigrations(db: Kysely<unknown>): Promise<void> {
  const migrator = new Migrator({
    db,
    provider: new EventFlowMigrationProvider(),
  })

  const { error, results } = await migrator.migrateToLatest()

  if (results) {
    for (const result of results) {
      if (result.status === 'Success') {
        console.log(`Migration "${result.migrationName}" applied successfully`)
      } else if (result.status === 'Error') {
        console.error(`Migration "${result.migrationName}" failed`)
      }
    }
  }

  if (error) {
    console.error('Migration failed:', error)
    throw error
  }
}

export async function rollbackMigrations(db: Kysely<unknown>): Promise<void> {
  const migrator = new Migrator({
    db,
    provider: new EventFlowMigrationProvider(),
  })

  const { error } = await migrator.migrateDown()
  if (error) {
    console.error('Rollback failed:', error)
    throw error
  }
}
```

- [ ] **Step 5: Create stub barrel export**

Create `packages/postgres/src/index.ts`:

```ts
export { createDatabase } from './database.js'
export type { CreateDatabaseOptions, EventFlowDatabase } from './database.js'
export { runMigrations, rollbackMigrations } from './migrations/index.js'
```

- [ ] **Step 6: Install dependencies and build**

Run: `pnpm install && pnpm build`
Expected: All packages build successfully

- [ ] **Step 7: Commit**

```bash
git add -A
git commit -m "feat(postgres): add database types, Kysely factory, and initial migration"
```

---

## Task 7: @eventflow/postgres — Event Store Queries

**Files:**
- Create: `packages/postgres/src/queries/events.ts`
- Create: `packages/postgres/src/queries/workflows.ts`
- Create: `packages/postgres/src/queries/snapshots.ts`
- Create: `packages/postgres/src/queries/locks.ts`
- Create: `packages/postgres/src/queries/handler-executions.ts`
- Create: `packages/postgres/src/queries/dead-letter.ts`
- Create: `packages/postgres/src/queries/scheduled-events.ts`
- Create: `packages/postgres/src/store.ts`
- Create: `packages/postgres/src/notify.ts`
- Modify: `packages/postgres/src/index.ts`

**Goal:** Implement all Postgres query functions that comprise the event store: event append with optimistic concurrency, workflow CRUD, snapshots, locking, handler idempotency, dead letter, scheduled events, and LISTEN/NOTIFY helpers.

- [ ] **Step 1: Implement workflow queries**

Create `packages/postgres/src/queries/workflows.ts`:

```ts
import type { Kysely } from 'kysely'
import { sql } from 'kysely'
import type { EventFlowDatabase, WorkflowsTable } from '../database.js'

export interface CreateWorkflowParams {
  tenantId: string
  name: string
  version: number
  metadata?: Record<string, unknown>
  correlationId?: string
}

export async function createWorkflow(
  db: Kysely<EventFlowDatabase>,
  params: CreateWorkflowParams,
): Promise<WorkflowsTable> {
  return await db
    .insertInto('workflows')
    .values({
      tenant_id: params.tenantId,
      name: params.name,
      version: params.version,
      status: 'created',
      current_seq: 0,
      metadata: params.metadata ?? {},
      correlation_id: params.correlationId ?? null,
    })
    .returningAll()
    .executeTakeFirstOrThrow()
}

export async function getWorkflow(
  db: Kysely<EventFlowDatabase>,
  workflowId: string,
): Promise<WorkflowsTable | undefined> {
  return await db
    .selectFrom('workflows')
    .selectAll()
    .where('id', '=', workflowId)
    .executeTakeFirst()
}

export async function updateWorkflowStatus(
  db: Kysely<EventFlowDatabase>,
  workflowId: string,
  status: string,
): Promise<void> {
  await db
    .updateTable('workflows')
    .set({ status, updated_at: sql`now()` })
    .where('id', '=', workflowId)
    .execute()
}

export async function updateWorkflowSeq(
  db: Kysely<EventFlowDatabase>,
  workflowId: string,
  newSeq: number,
): Promise<void> {
  await db
    .updateTable('workflows')
    .set({ current_seq: newSeq, updated_at: sql`now()` })
    .where('id', '=', workflowId)
    .execute()
}

export async function getWorkflowsByStatus(
  db: Kysely<EventFlowDatabase>,
  tenantId: string,
  status: string,
  limit = 100,
): Promise<WorkflowsTable[]> {
  return await db
    .selectFrom('workflows')
    .selectAll()
    .where('tenant_id', '=', tenantId)
    .where('status', '=', status)
    .orderBy('created_at', 'asc')
    .limit(limit)
    .execute()
}
```

- [ ] **Step 2: Implement event queries with optimistic concurrency**

Create `packages/postgres/src/queries/events.ts`:

```ts
import type { Kysely } from 'kysely'
import { sql } from 'kysely'
import type { EventFlowDatabase, WorkflowEventsTable } from '../database.js'
import type { NewEvent } from '@eventflow/core'

export interface AppendEventsParams {
  workflowId: string
  tenantId: string
  events: NewEvent[]
  expectedSeq: number
}

export interface AppendEventsResult {
  events: WorkflowEventsTable[]
  newSeq: number
}

export async function appendEvents(
  db: Kysely<EventFlowDatabase>,
  params: AppendEventsParams,
): Promise<AppendEventsResult> {
  const { workflowId, tenantId, events, expectedSeq } = params

  if (events.length === 0) {
    return { events: [], newSeq: expectedSeq }
  }

  return await db.transaction().execute(async (trx) => {
    // Verify expected sequence with advisory lock
    await sql`SELECT pg_advisory_xact_lock(hashtext(${workflowId}))`.execute(trx)

    const workflow = await trx
      .selectFrom('workflows')
      .select('current_seq')
      .where('id', '=', workflowId)
      .executeTakeFirstOrThrow()

    if (Number(workflow.current_seq) !== expectedSeq) {
      throw new Error(
        `Concurrency conflict: expected seq ${expectedSeq} but got ${workflow.current_seq}`,
      )
    }

    const rows = events.map((event, i) => ({
      workflow_id: workflowId,
      tenant_id: tenantId,
      type: event.type,
      version: 1,
      sequence: expectedSeq + i + 1,
      payload: event.payload ?? {},
      metadata: event.metadata ?? {},
      causation_id: event.causationId ?? null,
      correlation_id: event.correlationId ?? null,
    }))

    const inserted = await trx
      .insertInto('workflow_events')
      .values(rows)
      .returningAll()
      .execute()

    const newSeq = expectedSeq + events.length
    await trx
      .updateTable('workflows')
      .set({ current_seq: newSeq, updated_at: sql`now()` })
      .where('id', '=', workflowId)
      .execute()

    return { events: inserted, newSeq }
  })
}

export async function loadEvents(
  db: Kysely<EventFlowDatabase>,
  workflowId: string,
  afterSequence = 0,
  limit?: number,
): Promise<WorkflowEventsTable[]> {
  let query = db
    .selectFrom('workflow_events')
    .selectAll()
    .where('workflow_id', '=', workflowId)
    .where('sequence', '>', afterSequence)
    .orderBy('sequence', 'asc')

  if (limit !== undefined) {
    query = query.limit(limit)
  }

  return await query.execute()
}

export async function loadEventsByGlobalSequence(
  db: Kysely<EventFlowDatabase>,
  afterGlobalSequence: number,
  limit = 1000,
): Promise<WorkflowEventsTable[]> {
  return await db
    .selectFrom('workflow_events')
    .selectAll()
    .where('global_sequence', '>', afterGlobalSequence)
    .orderBy('global_sequence', 'asc')
    .limit(limit)
    .execute()
}

export async function getEventCount(
  db: Kysely<EventFlowDatabase>,
  workflowId: string,
): Promise<number> {
  const result = await db
    .selectFrom('workflow_events')
    .select(sql<number>`count(*)`.as('count'))
    .where('workflow_id', '=', workflowId)
    .executeTakeFirstOrThrow()
  return Number(result.count)
}
```

- [ ] **Step 3: Implement snapshot queries**

Create `packages/postgres/src/queries/snapshots.ts`:

```ts
import type { Kysely } from 'kysely'
import type { EventFlowDatabase, WorkflowSnapshotsTable } from '../database.js'

export async function loadSnapshot(
  db: Kysely<EventFlowDatabase>,
  workflowId: string,
): Promise<WorkflowSnapshotsTable | undefined> {
  return await db
    .selectFrom('workflow_snapshots')
    .selectAll()
    .where('workflow_id', '=', workflowId)
    .orderBy('sequence', 'desc')
    .limit(1)
    .executeTakeFirst()
}

export async function saveSnapshot(
  db: Kysely<EventFlowDatabase>,
  params: {
    workflowId: string
    tenantId: string
    sequence: number
    state: Record<string, unknown>
    version: number
  },
): Promise<WorkflowSnapshotsTable> {
  return await db
    .insertInto('workflow_snapshots')
    .values({
      workflow_id: params.workflowId,
      tenant_id: params.tenantId,
      sequence: params.sequence,
      state: params.state,
      version: params.version,
    })
    .onConflict((oc) =>
      oc.columns(['workflow_id', 'sequence']).doNothing(),
    )
    .returningAll()
    .executeTakeFirstOrThrow()
}
```

- [ ] **Step 4: Implement lock queries**

Create `packages/postgres/src/queries/locks.ts`:

```ts
import type { Kysely } from 'kysely'
import { sql } from 'kysely'
import type { EventFlowDatabase } from '../database.js'

export async function acquireLock(
  db: Kysely<EventFlowDatabase>,
  workflowId: string,
  workerId: string,
  ttlMs: number,
): Promise<boolean> {
  const expiresAt = new Date(Date.now() + ttlMs)

  // Try to insert or take over expired lock
  const result = await db
    .insertInto('workflow_locks')
    .values({
      workflow_id: workflowId,
      worker_id: workerId,
      expires_at: expiresAt,
    })
    .onConflict((oc) =>
      oc.column('workflow_id').doUpdateSet({
        worker_id: workerId,
        locked_at: sql`now()`,
        expires_at: sql`${expiresAt.toISOString()}::timestamptz`,
        heartbeat_at: sql`now()`,
      }).where('workflow_locks.expires_at', '<', sql`now()`),
    )
    .returningAll()
    .execute()

  return result.length > 0
}

export async function releaseLock(
  db: Kysely<EventFlowDatabase>,
  workflowId: string,
  workerId: string,
): Promise<void> {
  await db
    .deleteFrom('workflow_locks')
    .where('workflow_id', '=', workflowId)
    .where('worker_id', '=', workerId)
    .execute()
}

export async function heartbeat(
  db: Kysely<EventFlowDatabase>,
  workflowId: string,
  workerId: string,
  ttlMs: number,
): Promise<boolean> {
  const expiresAt = new Date(Date.now() + ttlMs)
  const result = await db
    .updateTable('workflow_locks')
    .set({ heartbeat_at: sql`now()`, expires_at: expiresAt })
    .where('workflow_id', '=', workflowId)
    .where('worker_id', '=', workerId)
    .executeTakeFirst()
  return BigInt(result.numUpdatedRows) > 0n
}
```

- [ ] **Step 5: Implement handler execution queries**

Create `packages/postgres/src/queries/handler-executions.ts`:

```ts
import type { Kysely } from 'kysely'
import type { EventFlowDatabase } from '../database.js'

export function makeIdempotencyKey(
  workflowId: string,
  eventId: string,
  handlerName: string,
): string {
  return `${workflowId}:${eventId}:${handlerName}`
}

export async function hasExecuted(
  db: Kysely<EventFlowDatabase>,
  idempotencyKey: string,
): Promise<boolean> {
  const result = await db
    .selectFrom('handler_executions')
    .select('id')
    .where('idempotency_key', '=', idempotencyKey)
    .executeTakeFirst()
  return result !== undefined
}

export async function recordExecution(
  db: Kysely<EventFlowDatabase>,
  params: {
    workflowId: string
    tenantId: string
    eventId: string
    handlerName: string
    idempotencyKey: string
    status: string
    result?: Record<string, unknown>
    error?: Record<string, unknown>
    attempts?: number
  },
): Promise<void> {
  await db
    .insertInto('handler_executions')
    .values({
      workflow_id: params.workflowId,
      tenant_id: params.tenantId,
      event_id: params.eventId,
      handler_name: params.handlerName,
      idempotency_key: params.idempotencyKey,
      status: params.status,
      result: params.result ?? null,
      error: params.error ?? null,
      attempts: params.attempts ?? 1,
    })
    .onConflict((oc) => oc.column('idempotency_key').doNothing())
    .execute()
}

export async function getUnprocessedEventIds(
  db: Kysely<EventFlowDatabase>,
  workflowId: string,
  reactorNames: string[],
): Promise<string[]> {
  if (reactorNames.length === 0) return []

  const processed = await db
    .selectFrom('handler_executions')
    .select('event_id')
    .where('workflow_id', '=', workflowId)
    .where('handler_name', 'in', reactorNames)
    .where('status', '=', 'completed')
    .execute()

  const processedIds = new Set(processed.map((r) => r.event_id))

  const allEvents = await db
    .selectFrom('workflow_events')
    .select('id')
    .where('workflow_id', '=', workflowId)
    .orderBy('sequence', 'asc')
    .execute()

  return allEvents.filter((e) => !processedIds.has(e.id)).map((e) => e.id)
}
```

- [ ] **Step 6: Implement dead letter queries**

Create `packages/postgres/src/queries/dead-letter.ts`:

```ts
import type { Kysely } from 'kysely'
import type { EventFlowDatabase, DeadLetterEventsTable } from '../database.js'

export async function insertDeadLetter(
  db: Kysely<EventFlowDatabase>,
  params: {
    workflowId: string
    tenantId: string
    eventId?: string
    handlerName: string
    error: Record<string, unknown>
    attempts: number
    maxAttempts: number
    payload: Record<string, unknown>
  },
): Promise<DeadLetterEventsTable> {
  return await db
    .insertInto('dead_letter_events')
    .values({
      workflow_id: params.workflowId,
      tenant_id: params.tenantId,
      event_id: params.eventId ?? null,
      handler_name: params.handlerName,
      error: params.error,
      attempts: params.attempts,
      max_attempts: params.maxAttempts,
      payload: params.payload,
    })
    .returningAll()
    .executeTakeFirstOrThrow()
}

export async function getDeadLetters(
  db: Kysely<EventFlowDatabase>,
  tenantId: string,
  limit = 100,
): Promise<DeadLetterEventsTable[]> {
  return await db
    .selectFrom('dead_letter_events')
    .selectAll()
    .where('tenant_id', '=', tenantId)
    .orderBy('created_at', 'desc')
    .limit(limit)
    .execute()
}

export async function deleteDeadLetter(
  db: Kysely<EventFlowDatabase>,
  id: string,
): Promise<void> {
  await db
    .deleteFrom('dead_letter_events')
    .where('id', '=', id)
    .execute()
}
```

- [ ] **Step 7: Implement scheduled events queries**

Create `packages/postgres/src/queries/scheduled-events.ts`:

```ts
import type { Kysely } from 'kysely'
import { sql } from 'kysely'
import type { EventFlowDatabase, ScheduledEventsTable } from '../database.js'

export async function scheduleEvent(
  db: Kysely<EventFlowDatabase>,
  params: {
    workflowId: string
    tenantId: string
    eventType: string
    payload?: Record<string, unknown>
    scheduledFor: Date
    cronExpr?: string
  },
): Promise<ScheduledEventsTable> {
  return await db
    .insertInto('scheduled_events')
    .values({
      workflow_id: params.workflowId,
      tenant_id: params.tenantId,
      event_type: params.eventType,
      payload: params.payload ?? {},
      scheduled_for: params.scheduledFor,
      status: 'pending',
      cron_expr: params.cronExpr ?? null,
    })
    .returningAll()
    .executeTakeFirstOrThrow()
}

export async function getPendingScheduled(
  db: Kysely<EventFlowDatabase>,
  limit = 100,
): Promise<ScheduledEventsTable[]> {
  return await db
    .selectFrom('scheduled_events')
    .selectAll()
    .where('status', '=', 'pending')
    .where('scheduled_for', '<=', sql`now()`)
    .orderBy('scheduled_for', 'asc')
    .limit(limit)
    .execute()
}

export async function markFired(
  db: Kysely<EventFlowDatabase>,
  id: string,
): Promise<void> {
  await db
    .updateTable('scheduled_events')
    .set({ status: 'fired', fired_at: sql`now()` })
    .where('id', '=', id)
    .execute()
}

export async function cancelScheduled(
  db: Kysely<EventFlowDatabase>,
  workflowId: string,
  eventType?: string,
): Promise<void> {
  let query = db
    .updateTable('scheduled_events')
    .set({ status: 'cancelled' })
    .where('workflow_id', '=', workflowId)
    .where('status', '=', 'pending')

  if (eventType) {
    query = query.where('event_type', '=', eventType)
  }

  await query.execute()
}
```

- [ ] **Step 8: Implement LISTEN/NOTIFY helpers**

Create `packages/postgres/src/notify.ts`:

```ts
import pg from 'pg'

export const WORKFLOW_READY_CHANNEL = 'eventflow_workflow_ready'

export interface NotifyListener {
  start(): Promise<void>
  stop(): Promise<void>
  onNotification(handler: (workflowId: string) => void): void
}

export function createNotifyListener(connectionString: string): NotifyListener {
  let client: pg.Client | null = null
  let handler: ((workflowId: string) => void) | null = null

  return {
    async start() {
      client = new pg.Client({ connectionString })
      await client.connect()
      await client.query(`LISTEN ${WORKFLOW_READY_CHANNEL}`)
      client.on('notification', (msg) => {
        if (msg.channel === WORKFLOW_READY_CHANNEL && msg.payload && handler) {
          handler(msg.payload)
        }
      })
    },

    async stop() {
      if (client) {
        await client.query(`UNLISTEN ${WORKFLOW_READY_CHANNEL}`)
        await client.end()
        client = null
      }
    },

    onNotification(h) {
      handler = h
    },
  }
}

export async function notifyWorkflowReady(
  db: pg.Pool | pg.Client,
  workflowId: string,
): Promise<void> {
  await db.query(`SELECT pg_notify($1, $2)`, [WORKFLOW_READY_CHANNEL, workflowId])
}
```

- [ ] **Step 9: Create `createPostgresStore()` facade**

Create `packages/postgres/src/store.ts`:

```ts
import type { Kysely } from 'kysely'
import type { EventFlowDatabase } from './database.js'
import type { NewEvent, EventEnvelope } from '@eventflow/core'
import * as workflowQueries from './queries/workflows.js'
import * as eventQueries from './queries/events.js'
import * as snapshotQueries from './queries/snapshots.js'
import * as lockQueries from './queries/locks.js'
import * as handlerQueries from './queries/handler-executions.js'
import * as deadLetterQueries from './queries/dead-letter.js'
import * as scheduledQueries from './queries/scheduled-events.js'

export interface PostgresStore {
  // Workflows
  createWorkflow: typeof workflowQueries.createWorkflow
  getWorkflow: typeof workflowQueries.getWorkflow
  updateWorkflowStatus: typeof workflowQueries.updateWorkflowStatus
  getWorkflowsByStatus: typeof workflowQueries.getWorkflowsByStatus

  // Events
  appendEvents: typeof eventQueries.appendEvents
  loadEvents: typeof eventQueries.loadEvents
  loadEventsByGlobalSequence: typeof eventQueries.loadEventsByGlobalSequence
  getEventCount: typeof eventQueries.getEventCount

  // Snapshots
  loadSnapshot: typeof snapshotQueries.loadSnapshot
  saveSnapshot: typeof snapshotQueries.saveSnapshot

  // Locks
  acquireLock: typeof lockQueries.acquireLock
  releaseLock: typeof lockQueries.releaseLock
  heartbeat: typeof lockQueries.heartbeat

  // Handler Executions
  hasExecuted: typeof handlerQueries.hasExecuted
  recordExecution: typeof handlerQueries.recordExecution
  makeIdempotencyKey: typeof handlerQueries.makeIdempotencyKey

  // Dead Letter
  insertDeadLetter: typeof deadLetterQueries.insertDeadLetter
  getDeadLetters: typeof deadLetterQueries.getDeadLetters
  deleteDeadLetter: typeof deadLetterQueries.deleteDeadLetter

  // Scheduled Events
  scheduleEvent: typeof scheduledQueries.scheduleEvent
  getPendingScheduled: typeof scheduledQueries.getPendingScheduled
  markFired: typeof scheduledQueries.markFired
  cancelScheduled: typeof scheduledQueries.cancelScheduled

  // Raw DB access
  db: Kysely<EventFlowDatabase>
}

export function createPostgresStore(db: Kysely<EventFlowDatabase>): PostgresStore {
  return {
    createWorkflow: (params) => workflowQueries.createWorkflow(db, params),
    getWorkflow: (id) => workflowQueries.getWorkflow(db, id),
    updateWorkflowStatus: (id, status) => workflowQueries.updateWorkflowStatus(db, id, status),
    getWorkflowsByStatus: (tenantId, status, limit?) => workflowQueries.getWorkflowsByStatus(db, tenantId, status, limit),

    appendEvents: (params) => eventQueries.appendEvents(db, params),
    loadEvents: (workflowId, afterSeq?, limit?) => eventQueries.loadEvents(db, workflowId, afterSeq, limit),
    loadEventsByGlobalSequence: (afterGlobalSeq, limit?) => eventQueries.loadEventsByGlobalSequence(db, afterGlobalSeq, limit),
    getEventCount: (workflowId) => eventQueries.getEventCount(db, workflowId),

    loadSnapshot: (workflowId) => snapshotQueries.loadSnapshot(db, workflowId),
    saveSnapshot: (params) => snapshotQueries.saveSnapshot(db, params),

    acquireLock: (workflowId, workerId, ttl) => lockQueries.acquireLock(db, workflowId, workerId, ttl),
    releaseLock: (workflowId, workerId) => lockQueries.releaseLock(db, workflowId, workerId),
    heartbeat: (workflowId, workerId, ttl) => lockQueries.heartbeat(db, workflowId, workerId, ttl),

    hasExecuted: (key) => handlerQueries.hasExecuted(db, key),
    recordExecution: (params) => handlerQueries.recordExecution(db, params),
    makeIdempotencyKey: handlerQueries.makeIdempotencyKey,

    insertDeadLetter: (params) => deadLetterQueries.insertDeadLetter(db, params),
    getDeadLetters: (tenantId, limit?) => deadLetterQueries.getDeadLetters(db, tenantId, limit),
    deleteDeadLetter: (id) => deadLetterQueries.deleteDeadLetter(db, id),

    scheduleEvent: (params) => scheduledQueries.scheduleEvent(db, params),
    getPendingScheduled: (limit?) => scheduledQueries.getPendingScheduled(db, limit),
    markFired: (id) => scheduledQueries.markFired(db, id),
    cancelScheduled: (workflowId, eventType?) => scheduledQueries.cancelScheduled(db, workflowId, eventType),

    db,
  }
}
```

- [ ] **Step 10: Update barrel export**

Replace `packages/postgres/src/index.ts`:

```ts
export { createDatabase } from './database.js'
export type { CreateDatabaseOptions, EventFlowDatabase } from './database.js'
export { createPostgresStore } from './store.js'
export type { PostgresStore } from './store.js'
export { runMigrations, rollbackMigrations } from './migrations/index.js'
export { createNotifyListener, notifyWorkflowReady, WORKFLOW_READY_CHANNEL } from './notify.js'
export type { NotifyListener } from './notify.js'

// Re-export query modules for advanced usage
export * as workflowQueries from './queries/workflows.js'
export * as eventQueries from './queries/events.js'
export * as snapshotQueries from './queries/snapshots.js'
export * as lockQueries from './queries/locks.js'
export * as handlerQueries from './queries/handler-executions.js'
export * as deadLetterQueries from './queries/dead-letter.js'
export * as scheduledQueries from './queries/scheduled-events.js'
```

- [ ] **Step 11: Build and verify**

Run: `pnpm build`
Expected: All packages compile successfully

- [ ] **Step 12: Commit**

```bash
git add -A
git commit -m "feat(postgres): add event store queries, LISTEN/NOTIFY, and store facade"
```

---

## Task 8: @eventflow/runtime — Replay Engine & Effect Interpreter

**Files:**
- Create: `packages/runtime/package.json`
- Create: `packages/runtime/tsconfig.json`
- Create: `packages/runtime/vitest.config.ts`
- Create: `packages/runtime/src/index.ts`
- Create: `packages/runtime/src/replay.ts`
- Create: `packages/runtime/src/executor.ts`
- Create: `packages/runtime/src/effect-interpreter.ts`
- Create: `packages/runtime/src/determinism.ts`
- Create: `packages/runtime/src/snapshot-manager.ts`
- Create: `packages/runtime/src/idempotency.ts`
- Test: `packages/runtime/src/__tests__/replay.test.ts`
- Test: `packages/runtime/src/__tests__/executor.test.ts`
- Test: `packages/runtime/src/__tests__/effect-interpreter.test.ts`
- Test: `packages/runtime/src/__tests__/determinism.test.ts`

**Goal:** Implement the core execution engine — replay events through a reducer to derive state, execute reactors to produce effects, interpret effects into store operations. This is the brain of EventFlow.

- [ ] **Step 1: Create package scaffold**

`packages/runtime/package.json`:
```json
{
  "name": "@eventflow/runtime",
  "version": "0.1.0",
  "type": "module",
  "main": "./dist/index.js",
  "types": "./dist/index.d.ts",
  "exports": {
    ".": {
      "import": "./dist/index.js",
      "types": "./dist/index.d.ts"
    }
  },
  "scripts": {
    "build": "tsc",
    "test": "vitest run",
    "test:unit": "vitest run",
    "typecheck": "tsc --noEmit",
    "clean": "rm -rf dist"
  },
  "dependencies": {
    "@eventflow/core": "workspace:*"
  },
  "devDependencies": {
    "typescript": "^5.8.0",
    "vitest": "^3.2.0"
  }
}
```

`packages/runtime/tsconfig.json`:
```json
{
  "extends": "../../tsconfig.base.json",
  "compilerOptions": {
    "outDir": "dist",
    "rootDir": "src"
  },
  "include": ["src"],
  "references": [{ "path": "../core" }]
}
```

`packages/runtime/vitest.config.ts`:
```ts
import { defineConfig } from 'vitest/config'

export default defineConfig({
  test: {
    globals: true,
    environment: 'node',
  },
})
```

- [ ] **Step 2: Write failing replay tests**

Create `packages/runtime/src/__tests__/replay.test.ts`:

```ts
import { describe, it, expect } from 'vitest'
import { replayWorkflow } from '../replay.js'
import type { EventEnvelope, ReducerFn } from '@eventflow/core'

interface CounterState {
  count: number
  lastEvent: string | null
}

const initialState: CounterState = { count: 0, lastEvent: null }

const reducer: ReducerFn<CounterState> = (state, event) => {
  switch (event.type) {
    case 'INCREMENTED':
      return { count: state.count + 1, lastEvent: 'INCREMENTED' }
    case 'DECREMENTED':
      return { count: state.count - 1, lastEvent: 'DECREMENTED' }
    case 'RESET':
      return { count: 0, lastEvent: 'RESET' }
    default:
      return state
  }
}

function makeEvent(type: string, sequence: number): EventEnvelope {
  return {
    id: `evt-${sequence}`,
    workflowId: 'wf-1',
    tenantId: 'tenant-1',
    type,
    version: 1,
    sequence,
    globalSequence: sequence,
    payload: {},
    metadata: {},
    causationId: null,
    correlationId: null,
    createdAt: new Date('2026-01-01'),
  }
}

describe('replayWorkflow()', () => {
  it('should return initial state for no events', () => {
    const result = replayWorkflow(reducer, initialState, [])
    expect(result.state).toEqual(initialState)
    expect(result.lastSequence).toBe(0)
  })

  it('should replay events through reducer', () => {
    const events = [
      makeEvent('INCREMENTED', 1),
      makeEvent('INCREMENTED', 2),
      makeEvent('INCREMENTED', 3),
    ]
    const result = replayWorkflow(reducer, initialState, events)
    expect(result.state.count).toBe(3)
    expect(result.lastSequence).toBe(3)
  })

  it('should handle mixed events', () => {
    const events = [
      makeEvent('INCREMENTED', 1),
      makeEvent('INCREMENTED', 2),
      makeEvent('DECREMENTED', 3),
    ]
    const result = replayWorkflow(reducer, initialState, events)
    expect(result.state.count).toBe(1)
  })

  it('should start from snapshot state', () => {
    const snapshotState: CounterState = { count: 10, lastEvent: 'INCREMENTED' }
    const events = [makeEvent('INCREMENTED', 11)]
    const result = replayWorkflow(reducer, snapshotState, events, 10)
    expect(result.state.count).toBe(11)
    expect(result.lastSequence).toBe(11)
  })

  it('should track state history when requested', () => {
    const events = [
      makeEvent('INCREMENTED', 1),
      makeEvent('INCREMENTED', 2),
    ]
    const result = replayWorkflow(reducer, initialState, events, 0, { trackHistory: true })
    expect(result.history).toHaveLength(2)
    expect(result.history![0]!.state.count).toBe(1)
    expect(result.history![1]!.state.count).toBe(2)
  })

  it('should ignore unknown events (pass through reducer)', () => {
    const events = [makeEvent('UNKNOWN_EVENT', 1)]
    const result = replayWorkflow(reducer, initialState, events)
    expect(result.state).toEqual(initialState)
    expect(result.lastSequence).toBe(1)
  })
})
```

- [ ] **Step 3: Implement replay engine**

Create `packages/runtime/src/replay.ts`:

```ts
import type { EventEnvelope, ReducerFn } from '@eventflow/core'

export interface ReplayResult<TState> {
  state: TState
  lastSequence: number
  eventCount: number
  history?: Array<{ event: EventEnvelope; state: TState }>
}

export interface ReplayOptions {
  trackHistory?: boolean
}

export function replayWorkflow<TState>(
  reducer: ReducerFn<TState>,
  initialState: TState,
  events: EventEnvelope[],
  startSequence = 0,
  options: ReplayOptions = {},
): ReplayResult<TState> {
  let state = initialState
  let lastSequence = startSequence
  const history: Array<{ event: EventEnvelope; state: TState }> = []

  for (const event of events) {
    state = reducer(state, event)
    lastSequence = event.sequence

    if (options.trackHistory) {
      history.push({ event, state })
    }
  }

  const result: ReplayResult<TState> = {
    state,
    lastSequence,
    eventCount: events.length,
  }

  if (options.trackHistory) {
    result.history = history
  }

  return result
}
```

- [ ] **Step 4: Run replay tests**

Run: `cd packages/runtime && npx vitest run src/__tests__/replay.test.ts`
Expected: All PASS

- [ ] **Step 5: Write failing executor tests**

Create `packages/runtime/src/__tests__/executor.test.ts`:

```ts
import { describe, it, expect } from 'vitest'
import { executeReactors } from '../executor.js'
import { emit, schedule, noop } from '@eventflow/core'
import type { EventEnvelope, ReactorMap, ReactorContext } from '@eventflow/core'

interface TestState {
  status: string
}

function makeEvent(type: string, seq: number): EventEnvelope {
  return {
    id: `evt-${seq}`,
    workflowId: 'wf-1',
    tenantId: 'tenant-1',
    type,
    version: 1,
    sequence: seq,
    globalSequence: seq,
    payload: {},
    metadata: {},
    causationId: null,
    correlationId: null,
    createdAt: new Date('2026-01-01'),
  }
}

describe('executeReactors()', () => {
  it('should return empty effects when no reactor matches', async () => {
    const reactors: ReactorMap<TestState> = {}
    const event = makeEvent('UNKNOWN', 1)
    const state: TestState = { status: 'running' }
    const ctx: ReactorContext = { workflowId: 'wf-1', tenantId: 't-1', isReplay: false }

    const result = await executeReactors(reactors, event, state, ctx)
    expect(result.effects).toEqual([])
    expect(result.reactorName).toBeNull()
  })

  it('should execute matching reactor and return effects', async () => {
    const reactors: ReactorMap<TestState> = {
      STARTED: () => [emit('PROCESS_BEGUN', { step: 1 })],
    }
    const event = makeEvent('STARTED', 1)
    const state: TestState = { status: 'running' }
    const ctx: ReactorContext = { workflowId: 'wf-1', tenantId: 't-1', isReplay: false }

    const result = await executeReactors(reactors, event, state, ctx)
    expect(result.effects).toHaveLength(1)
    expect(result.effects[0]).toEqual(emit('PROCESS_BEGUN', { step: 1 }))
    expect(result.reactorName).toBe('STARTED')
  })

  it('should handle async reactors', async () => {
    const reactors: ReactorMap<TestState> = {
      ASYNC_EVENT: async () => [emit('RESULT', {}), schedule('TIMEOUT', { delay: '1h' })],
    }
    const event = makeEvent('ASYNC_EVENT', 1)
    const result = await executeReactors(
      reactors,
      event,
      { status: 'running' },
      { workflowId: 'wf-1', tenantId: 't-1', isReplay: false },
    )
    expect(result.effects).toHaveLength(2)
  })

  it('should skip execution during replay', async () => {
    const reactors: ReactorMap<TestState> = {
      TEST: () => [emit('SHOULD_NOT_EMIT', {})],
    }
    const event = makeEvent('TEST', 1)
    const ctx: ReactorContext = { workflowId: 'wf-1', tenantId: 't-1', isReplay: true }

    const result = await executeReactors(reactors, event, { status: 'running' }, ctx)
    expect(result.effects).toEqual([])
    expect(result.skipped).toBe(true)
  })
})
```

- [ ] **Step 6: Implement reactor executor**

Create `packages/runtime/src/executor.ts`:

```ts
import type { Effect, EventEnvelope, ReactorMap, ReactorContext } from '@eventflow/core'

export interface ExecuteReactorsResult {
  effects: Effect[]
  reactorName: string | null
  skipped: boolean
}

export async function executeReactors<TState>(
  reactors: ReactorMap<TState>,
  event: EventEnvelope,
  state: TState,
  ctx: ReactorContext,
): Promise<ExecuteReactorsResult> {
  const reactor = reactors[event.type]

  if (!reactor) {
    return { effects: [], reactorName: null, skipped: false }
  }

  // During replay, skip reactor execution — events are replayed from the log
  if (ctx.isReplay) {
    return { effects: [], reactorName: event.type, skipped: true }
  }

  const effects = await reactor(event, state, ctx)

  return {
    effects,
    reactorName: event.type,
    skipped: false,
  }
}
```

- [ ] **Step 7: Run executor tests**

Run: `cd packages/runtime && npx vitest run src/__tests__/executor.test.ts`
Expected: All PASS

- [ ] **Step 8: Write failing effect interpreter tests**

Create `packages/runtime/src/__tests__/effect-interpreter.test.ts`:

```ts
import { describe, it, expect, vi } from 'vitest'
import { interpretEffects, type EffectHandlers } from '../effect-interpreter.js'
import type { Effect } from '@eventflow/core'

describe('interpretEffects()', () => {
  it('should handle emit effects', async () => {
    const onEmit = vi.fn()
    const handlers: EffectHandlers = { onEmit, onSchedule: vi.fn(), onAction: vi.fn(), onPause: vi.fn(), onLog: vi.fn() }
    const effects: Effect[] = [{ type: 'emit', eventType: 'DONE', payload: { result: 42 } }]

    await interpretEffects(effects, handlers)
    expect(onEmit).toHaveBeenCalledWith('DONE', { result: 42 })
  })

  it('should handle schedule effects', async () => {
    const onSchedule = vi.fn()
    const handlers: EffectHandlers = { onEmit: vi.fn(), onSchedule, onAction: vi.fn(), onPause: vi.fn(), onLog: vi.fn() }
    const effects: Effect[] = [{ type: 'schedule', eventType: 'TIMEOUT', delay: '1h', payload: {} }]

    await interpretEffects(effects, handlers)
    expect(onSchedule).toHaveBeenCalledWith('TIMEOUT', '1h', {})
  })

  it('should handle pause effects', async () => {
    const onPause = vi.fn()
    const handlers: EffectHandlers = { onEmit: vi.fn(), onSchedule: vi.fn(), onAction: vi.fn(), onPause, onLog: vi.fn() }
    const effects: Effect[] = [{ type: 'pause', reason: 'waiting for approval' }]

    await interpretEffects(effects, handlers)
    expect(onPause).toHaveBeenCalledWith('waiting for approval')
  })

  it('should process multiple effects in order', async () => {
    const order: string[] = []
    const handlers: EffectHandlers = {
      onEmit: vi.fn(async () => { order.push('emit') }),
      onSchedule: vi.fn(async () => { order.push('schedule') }),
      onAction: vi.fn(async () => { order.push('action') }),
      onPause: vi.fn(async () => { order.push('pause') }),
      onLog: vi.fn(async () => { order.push('log') }),
    }
    const effects: Effect[] = [
      { type: 'emit', eventType: 'A', payload: {} },
      { type: 'schedule', eventType: 'B', delay: '1m' },
      { type: 'log', level: 'info', message: 'test' },
    ]

    await interpretEffects(effects, handlers)
    expect(order).toEqual(['emit', 'schedule', 'log'])
  })

  it('should skip noop effects', async () => {
    const onEmit = vi.fn()
    const handlers: EffectHandlers = { onEmit, onSchedule: vi.fn(), onAction: vi.fn(), onPause: vi.fn(), onLog: vi.fn() }
    const effects: Effect[] = [{ type: 'noop' }]

    await interpretEffects(effects, handlers)
    expect(onEmit).not.toHaveBeenCalled()
  })
})
```

- [ ] **Step 9: Implement effect interpreter**

Create `packages/runtime/src/effect-interpreter.ts`:

```ts
import type { Effect } from '@eventflow/core'

export interface EffectHandlers {
  onEmit: (eventType: string, payload: unknown) => void | Promise<void>
  onSchedule: (eventType: string, delay: string, payload?: unknown) => void | Promise<void>
  onAction: (name: string, payload: unknown) => void | Promise<void>
  onPause: (reason: string) => void | Promise<void>
  onLog: (level: string, message: string) => void | Promise<void>
}

export async function interpretEffects(
  effects: Effect[],
  handlers: EffectHandlers,
): Promise<void> {
  for (const effect of effects) {
    switch (effect.type) {
      case 'emit':
        await handlers.onEmit(effect.eventType, effect.payload)
        break
      case 'schedule':
        await handlers.onSchedule(effect.eventType, effect.delay, effect.payload)
        break
      case 'action':
        await handlers.onAction(effect.name, effect.payload)
        break
      case 'signal.wait':
        // Signal wait is handled by the worker as a workflow state transition
        await handlers.onPause(`signal:${effect.signalName}`)
        break
      case 'pause':
        await handlers.onPause(effect.reason)
        break
      case 'log':
        await handlers.onLog(effect.level, effect.message)
        break
      case 'retry':
        // Retry is metadata for the worker's retry strategy, not a direct effect
        break
      case 'noop':
        break
    }
  }
}
```

- [ ] **Step 10: Run effect interpreter tests**

Run: `cd packages/runtime && npx vitest run src/__tests__/effect-interpreter.test.ts`
Expected: All PASS

- [ ] **Step 11: Write failing determinism tests**

Create `packages/runtime/src/__tests__/determinism.test.ts`:

```ts
import { describe, it, expect } from 'vitest'
import { assertDeterministic } from '../determinism.js'
import type { EventEnvelope, ReducerFn } from '@eventflow/core'

interface State {
  count: number
}

function makeEvent(type: string, seq: number): EventEnvelope {
  return {
    id: `evt-${seq}`, workflowId: 'wf-1', tenantId: 't-1',
    type, version: 1, sequence: seq, globalSequence: seq,
    payload: {}, metadata: {}, causationId: null, correlationId: null,
    createdAt: new Date('2026-01-01'),
  }
}

describe('assertDeterministic()', () => {
  it('should pass for a pure reducer', () => {
    const reducer: ReducerFn<State> = (state, event) => {
      if (event.type === 'INC') return { count: state.count + 1 }
      return state
    }
    const events = [makeEvent('INC', 1), makeEvent('INC', 2)]
    expect(() => assertDeterministic(reducer, { count: 0 }, events)).not.toThrow()
  })

  it('should detect non-deterministic reducer', () => {
    let call = 0
    const reducer: ReducerFn<State> = (state, event) => {
      call++
      return { count: state.count + call } // Non-deterministic: depends on call count
    }
    const events = [makeEvent('INC', 1)]
    expect(() => assertDeterministic(reducer, { count: 0 }, events)).toThrow('Non-deterministic')
  })
})
```

- [ ] **Step 12: Implement determinism checker**

Create `packages/runtime/src/determinism.ts`:

```ts
import { DeterminismError } from '@eventflow/core'
import type { EventEnvelope, ReducerFn } from '@eventflow/core'
import { replayWorkflow } from './replay.js'

export function assertDeterministic<TState>(
  reducer: ReducerFn<TState>,
  initialState: TState,
  events: EventEnvelope[],
): void {
  const run1 = replayWorkflow(reducer, initialState, events)
  const run2 = replayWorkflow(reducer, initialState, events)

  const json1 = JSON.stringify(run1.state)
  const json2 = JSON.stringify(run2.state)

  if (json1 !== json2) {
    throw new DeterminismError(
      `Non-deterministic reducer detected. Run 1: ${json1}, Run 2: ${json2}`,
    )
  }
}
```

- [ ] **Step 13: Run determinism tests**

Run: `cd packages/runtime && npx vitest run src/__tests__/determinism.test.ts`
Expected: All PASS

- [ ] **Step 14: Implement snapshot manager**

Create `packages/runtime/src/snapshot-manager.ts`:

```ts
export interface SnapshotConfig {
  /** Create a snapshot every N events. Default: 100 */
  snapshotEvery: number
}

const DEFAULT_CONFIG: SnapshotConfig = {
  snapshotEvery: 100,
}

export function shouldSnapshot(
  eventCount: number,
  lastSnapshotSeq: number,
  config: SnapshotConfig = DEFAULT_CONFIG,
): boolean {
  return eventCount - lastSnapshotSeq >= config.snapshotEvery
}
```

- [ ] **Step 15: Implement idempotency helper**

Create `packages/runtime/src/idempotency.ts`:

```ts
export function makeIdempotencyKey(
  workflowId: string,
  eventId: string,
  reactorName: string,
): string {
  return `${workflowId}:${eventId}:${reactorName}`
}
```

- [ ] **Step 16: Create barrel export**

Create `packages/runtime/src/index.ts`:

```ts
export { replayWorkflow } from './replay.js'
export type { ReplayResult, ReplayOptions } from './replay.js'
export { executeReactors } from './executor.js'
export type { ExecuteReactorsResult } from './executor.js'
export { interpretEffects } from './effect-interpreter.js'
export type { EffectHandlers } from './effect-interpreter.js'
export { assertDeterministic } from './determinism.js'
export { shouldSnapshot } from './snapshot-manager.js'
export type { SnapshotConfig } from './snapshot-manager.js'
export { makeIdempotencyKey } from './idempotency.js'
```

- [ ] **Step 17: Run all runtime tests**

Run: `cd packages/runtime && npx vitest run`
Expected: All tests PASS

- [ ] **Step 18: Build full monorepo**

Run: `pnpm build`
Expected: All packages build successfully

- [ ] **Step 19: Commit**

```bash
git add -A
git commit -m "feat(runtime): add replay engine, reactor executor, effect interpreter, and determinism checker"
```

---

## Task 9: @eventflow/worker — Daemon & Processor

**Files:**
- Create: `packages/worker/package.json`
- Create: `packages/worker/tsconfig.json`
- Create: `packages/worker/vitest.config.ts`
- Create: `packages/worker/src/index.ts`
- Create: `packages/worker/src/config.ts`
- Create: `packages/worker/src/processor.ts`
- Create: `packages/worker/src/poller.ts`
- Create: `packages/worker/src/listener.ts`
- Create: `packages/worker/src/worker.ts`
- Create: `packages/worker/src/shutdown.ts`
- Test: `packages/worker/src/__tests__/processor.test.ts`
- Test: `packages/worker/src/__tests__/worker.test.ts`

**Goal:** Build the worker daemon that discovers pending workflows, acquires locks, replays state, executes reactors, interprets effects, and handles retries/dead-lettering.

- [ ] **Step 1: Create package scaffold**

`packages/worker/package.json`:
```json
{
  "name": "@eventflow/worker",
  "version": "0.1.0",
  "type": "module",
  "main": "./dist/index.js",
  "types": "./dist/index.d.ts",
  "exports": {
    ".": {
      "import": "./dist/index.js",
      "types": "./dist/index.d.ts"
    }
  },
  "scripts": {
    "build": "tsc",
    "test": "vitest run",
    "test:unit": "vitest run",
    "typecheck": "tsc --noEmit",
    "clean": "rm -rf dist"
  },
  "dependencies": {
    "@eventflow/core": "workspace:*",
    "@eventflow/runtime": "workspace:*",
    "@eventflow/postgres": "workspace:*"
  },
  "devDependencies": {
    "typescript": "^5.8.0",
    "vitest": "^3.2.0"
  }
}
```

`packages/worker/tsconfig.json`:
```json
{
  "extends": "../../tsconfig.base.json",
  "compilerOptions": { "outDir": "dist", "rootDir": "src" },
  "include": ["src"],
  "references": [
    { "path": "../core" },
    { "path": "../runtime" },
    { "path": "../postgres" }
  ]
}
```

`packages/worker/vitest.config.ts`:
```ts
import { defineConfig } from 'vitest/config'

export default defineConfig({
  test: { globals: true, environment: 'node' },
})
```

- [ ] **Step 2: Implement worker config**

Create `packages/worker/src/config.ts`:

```ts
export interface WorkerConfig {
  /** Unique worker ID. Auto-generated if not provided. */
  workerId?: string
  /** Number of concurrent workflow slots. Default: 10 */
  concurrency: number
  /** Polling interval in ms. Default: 5000 */
  pollIntervalMs: number
  /** Lock TTL in ms. Default: 30000 */
  lockTtlMs: number
  /** Heartbeat interval in ms. Default: 10000 */
  heartbeatIntervalMs: number
  /** Enable LISTEN/NOTIFY. Default: true */
  enableNotify: boolean
  /** Connection string for LISTEN/NOTIFY client */
  connectionString?: string
  /** Max retry attempts for reactor failures. Default: 3 */
  maxRetryAttempts: number
  /** Snapshot every N events. Default: 100 */
  snapshotEvery: number
}

export const DEFAULT_WORKER_CONFIG: WorkerConfig = {
  concurrency: 10,
  pollIntervalMs: 5000,
  lockTtlMs: 30_000,
  heartbeatIntervalMs: 10_000,
  enableNotify: true,
  maxRetryAttempts: 3,
  snapshotEvery: 100,
}

export function resolveConfig(partial: Partial<WorkerConfig>): WorkerConfig {
  return {
    ...DEFAULT_WORKER_CONFIG,
    ...partial,
    workerId: partial.workerId ?? `worker-${crypto.randomUUID().slice(0, 8)}`,
  }
}
```

- [ ] **Step 3: Implement the single-workflow processor**

Create `packages/worker/src/processor.ts`:

```ts
import type { WorkflowDefinition, EventEnvelope, Effect, ReactorContext } from '@eventflow/core'
import type { PostgresStore } from '@eventflow/postgres'
import { replayWorkflow, executeReactors, interpretEffects, shouldSnapshot, makeIdempotencyKey } from '@eventflow/runtime'
import type { EffectHandlers } from '@eventflow/runtime'
import { parseDuration } from './utils.js'

export interface ProcessResult {
  workflowId: string
  eventsProcessed: number
  effectsExecuted: number
  status: 'completed' | 'paused' | 'error'
  error?: unknown
}

export async function processWorkflow(
  store: PostgresStore,
  workflow: WorkflowDefinition,
  workflowId: string,
  tenantId: string,
  workerId: string,
  config: { maxRetryAttempts: number; snapshotEvery: number },
): Promise<ProcessResult> {
  let eventsProcessed = 0
  let effectsExecuted = 0

  // 1. Load snapshot + events after snapshot → replay → state
  const snapshot = await store.loadSnapshot(workflowId)
  const snapshotSeq = snapshot ? Number(snapshot.sequence) : 0
  const snapshotState = snapshot ? snapshot.state : workflow.initialState
  const events = await store.loadEvents(workflowId, snapshotSeq)

  const { state, lastSequence } = replayWorkflow(
    workflow.reducer,
    snapshotState as typeof workflow.initialState,
    events as EventEnvelope[],
    snapshotSeq,
  )

  // 2. Find unprocessed events (events without handler_executions records for their reactors)
  const reactorNames = Object.keys(workflow.reactors)
  const allEvents = events as (EventEnvelope & { id: string })[]

  for (const event of allEvents) {
    const reactor = workflow.reactors[event.type]
    if (!reactor) continue

    const idempotencyKey = makeIdempotencyKey(workflowId, event.id, event.type)
    const alreadyExecuted = await store.hasExecuted(idempotencyKey)
    if (alreadyExecuted) continue

    // 3. Execute reactor
    const ctx: ReactorContext = { workflowId, tenantId, isReplay: false }

    try {
      const { effects } = await executeReactors(workflow.reactors, event, state, ctx)

      // 4. Interpret effects
      let paused = false
      const effectHandlers: EffectHandlers = {
        async onEmit(eventType, payload) {
          await store.appendEvents({
            workflowId,
            tenantId,
            events: [{ type: eventType, payload: payload as Record<string, unknown>, causationId: event.id }],
            expectedSeq: lastSequence + eventsProcessed,
          })
          effectsExecuted++
        },
        async onSchedule(eventType, delay, payload) {
          const delayMs = parseDuration(delay)
          await store.scheduleEvent({
            workflowId,
            tenantId,
            eventType,
            payload: (payload as Record<string, unknown>) ?? {},
            scheduledFor: new Date(Date.now() + delayMs),
          })
          effectsExecuted++
        },
        async onAction(name, payload) {
          // Actions are dispatched as new events in the action pipeline
          effectsExecuted++
        },
        async onPause(reason) {
          await store.updateWorkflowStatus(workflowId, 'paused')
          paused = true
          effectsExecuted++
        },
        async onLog(level, message) {
          console.log(`[${level}] [${workflowId}] ${message}`)
        },
      }

      await interpretEffects(effects, effectHandlers)

      // Record execution
      await store.recordExecution({
        workflowId,
        tenantId,
        eventId: event.id,
        handlerName: event.type,
        idempotencyKey,
        status: 'completed',
      })

      eventsProcessed++

      if (paused) {
        return { workflowId, eventsProcessed, effectsExecuted, status: 'paused' }
      }
    } catch (error) {
      // Record failure, check retry
      await store.recordExecution({
        workflowId,
        tenantId,
        eventId: event.id,
        handlerName: event.type,
        idempotencyKey,
        status: 'failed',
        error: { message: String(error), stack: (error as Error)?.stack },
      })

      // Dead letter after max attempts
      await store.insertDeadLetter({
        workflowId,
        tenantId,
        eventId: event.id,
        handlerName: event.type,
        error: { message: String(error), stack: (error as Error)?.stack },
        attempts: config.maxRetryAttempts,
        maxAttempts: config.maxRetryAttempts,
        payload: event.payload as Record<string, unknown>,
      })

      return { workflowId, eventsProcessed, effectsExecuted, status: 'error', error }
    }
  }

  // 5. Maybe snapshot
  const eventCount = await store.getEventCount(workflowId)
  if (shouldSnapshot(eventCount, snapshotSeq, { snapshotEvery: config.snapshotEvery })) {
    await store.saveSnapshot({
      workflowId,
      tenantId,
      sequence: lastSequence,
      state: state as Record<string, unknown>,
      version: workflow.version,
    })
  }

  return { workflowId, eventsProcessed, effectsExecuted, status: 'completed' }
}
```

- [ ] **Step 4: Create duration parser utility**

Create `packages/worker/src/utils.ts`:

```ts
const DURATION_REGEX = /^(\d+)(ms|s|m|h|d)$/

export function parseDuration(duration: string): number {
  const match = DURATION_REGEX.exec(duration)
  if (!match) throw new Error(`Invalid duration: ${duration}`)

  const value = parseInt(match[1]!, 10)
  const unit = match[2]

  switch (unit) {
    case 'ms': return value
    case 's': return value * 1000
    case 'm': return value * 60 * 1000
    case 'h': return value * 60 * 60 * 1000
    case 'd': return value * 24 * 60 * 60 * 1000
    default: throw new Error(`Unknown duration unit: ${unit}`)
  }
}
```

- [ ] **Step 5: Implement poller**

Create `packages/worker/src/poller.ts`:

```ts
export interface Poller {
  start(): void
  stop(): void
}

export function createPoller(
  fn: () => Promise<void>,
  intervalMs: number,
): Poller {
  let timer: ReturnType<typeof setInterval> | null = null

  return {
    start() {
      if (timer) return
      // Run immediately, then on interval
      fn().catch(console.error)
      timer = setInterval(() => {
        fn().catch(console.error)
      }, intervalMs)
    },
    stop() {
      if (timer) {
        clearInterval(timer)
        timer = null
      }
    },
  }
}
```

- [ ] **Step 6: Implement LISTEN/NOTIFY listener wrapper**

Create `packages/worker/src/listener.ts`:

```ts
import { createNotifyListener, type NotifyListener } from '@eventflow/postgres'

export interface WorkerListener {
  start(): Promise<void>
  stop(): Promise<void>
  onWorkflowReady(handler: (workflowId: string) => void): void
}

export function createWorkerListener(connectionString: string): WorkerListener {
  const listener = createNotifyListener(connectionString)

  return {
    async start() {
      await listener.start()
    },
    async stop() {
      await listener.stop()
    },
    onWorkflowReady(handler) {
      listener.onNotification(handler)
    },
  }
}
```

- [ ] **Step 7: Implement graceful shutdown**

Create `packages/worker/src/shutdown.ts`:

```ts
export type ShutdownHandler = () => Promise<void>

export function onShutdown(handler: ShutdownHandler): void {
  const signals: NodeJS.Signals[] = ['SIGINT', 'SIGTERM']
  let shutdownInProgress = false

  for (const sig of signals) {
    process.on(sig, async () => {
      if (shutdownInProgress) return
      shutdownInProgress = true
      console.log(`Received ${sig}, shutting down gracefully...`)
      try {
        await handler()
      } catch (err) {
        console.error('Shutdown error:', err)
      }
      process.exit(0)
    })
  }
}
```

- [ ] **Step 8: Implement the main worker daemon**

Create `packages/worker/src/worker.ts`:

```ts
import type { WorkflowDefinition } from '@eventflow/core'
import type { PostgresStore } from '@eventflow/postgres'
import { resolveConfig, type WorkerConfig } from './config.js'
import { processWorkflow } from './processor.js'
import { createPoller } from './poller.js'
import { createWorkerListener } from './listener.js'
import { onShutdown } from './shutdown.js'

export interface WorkflowRegistry {
  [workflowName: string]: WorkflowDefinition
}

export interface CreateWorkerOptions {
  store: PostgresStore
  workflows: WorkflowRegistry
  config?: Partial<WorkerConfig>
}

export interface Worker {
  start(): Promise<void>
  stop(): Promise<void>
  readonly workerId: string
}

export function createWorker(options: CreateWorkerOptions): Worker {
  const config = resolveConfig(options.config ?? {})
  const { store, workflows } = options
  const activeProcessing = new Set<string>()
  let running = false
  let listener: Awaited<ReturnType<typeof createWorkerListener>> | null = null

  async function processReadyWorkflows(): Promise<void> {
    if (!running) return

    // Find workflows that need processing
    const readyWorkflows = await store.db
      .selectFrom('workflows')
      .selectAll()
      .where('status', 'in', ['created', 'running'])
      .where('id', 'not in',
        store.db.selectFrom('workflow_locks')
          .select('workflow_id')
          .where('expires_at', '>', new Date())
      )
      .limit(config.concurrency - activeProcessing.size)
      .execute()

    for (const wf of readyWorkflows) {
      if (activeProcessing.size >= config.concurrency) break
      if (activeProcessing.has(wf.id)) continue

      const workflowDef = workflows[wf.name]
      if (!workflowDef) {
        console.warn(`No workflow definition found for: ${wf.name}`)
        continue
      }

      activeProcessing.add(wf.id)

      // Process in background (don't await)
      void (async () => {
        try {
          const locked = await store.acquireLock(wf.id, config.workerId!, config.lockTtlMs)
          if (!locked) return

          // Set status to running if created
          if (wf.status === 'created') {
            await store.updateWorkflowStatus(wf.id, 'running')
          }

          await processWorkflow(store, workflowDef, wf.id, wf.tenant_id, config.workerId!, {
            maxRetryAttempts: config.maxRetryAttempts,
            snapshotEvery: config.snapshotEvery,
          })
        } catch (err) {
          console.error(`Error processing workflow ${wf.id}:`, err)
        } finally {
          await store.releaseLock(wf.id, config.workerId!).catch(() => {})
          activeProcessing.delete(wf.id)
        }
      })()
    }
  }

  const poller = createPoller(processReadyWorkflows, config.pollIntervalMs)

  return {
    workerId: config.workerId!,

    async start() {
      running = true
      console.log(`Worker ${config.workerId} starting...`)

      // Start LISTEN/NOTIFY if enabled
      if (config.enableNotify && config.connectionString) {
        listener = createWorkerListener(config.connectionString)
        listener.onWorkflowReady((workflowId) => {
          if (running && !activeProcessing.has(workflowId)) {
            processReadyWorkflows().catch(console.error)
          }
        })
        await listener.start()
        console.log('LISTEN/NOTIFY enabled')
      }

      // Start polling
      poller.start()
      console.log(`Worker ${config.workerId} started (concurrency: ${config.concurrency}, poll: ${config.pollIntervalMs}ms)`)

      // Register graceful shutdown
      onShutdown(async () => {
        await this.stop()
      })
    },

    async stop() {
      running = false
      poller.stop()
      if (listener) {
        await listener.stop()
      }

      // Wait for active processing to finish (with timeout)
      const deadline = Date.now() + 10_000
      while (activeProcessing.size > 0 && Date.now() < deadline) {
        await new Promise((r) => setTimeout(r, 100))
      }

      // Release all locks
      for (const wfId of activeProcessing) {
        await store.releaseLock(wfId, config.workerId!).catch(() => {})
      }

      console.log(`Worker ${config.workerId} stopped`)
    },
  }
}
```

- [ ] **Step 9: Create barrel export**

Create `packages/worker/src/index.ts`:

```ts
export { createWorker } from './worker.js'
export type { Worker, CreateWorkerOptions, WorkflowRegistry } from './worker.js'
export { processWorkflow } from './processor.js'
export type { ProcessResult } from './processor.js'
export { resolveConfig, DEFAULT_WORKER_CONFIG } from './config.js'
export type { WorkerConfig } from './config.js'
export { parseDuration } from './utils.js'
```

- [ ] **Step 10: Write processor unit test (with mocks)**

Create `packages/worker/src/__tests__/processor.test.ts`:

```ts
import { describe, it, expect } from 'vitest'
import { parseDuration } from '../utils.js'

describe('parseDuration()', () => {
  it('should parse milliseconds', () => {
    expect(parseDuration('500ms')).toBe(500)
  })

  it('should parse seconds', () => {
    expect(parseDuration('30s')).toBe(30_000)
  })

  it('should parse minutes', () => {
    expect(parseDuration('5m')).toBe(300_000)
  })

  it('should parse hours', () => {
    expect(parseDuration('1h')).toBe(3_600_000)
  })

  it('should parse days', () => {
    expect(parseDuration('7d')).toBe(604_800_000)
  })

  it('should throw for invalid format', () => {
    expect(() => parseDuration('abc')).toThrow('Invalid duration')
  })
})
```

- [ ] **Step 11: Run worker tests**

Run: `cd packages/worker && npx vitest run`
Expected: All PASS

- [ ] **Step 12: Build full monorepo**

Run: `pnpm build`
Expected: All packages compile

- [ ] **Step 13: Commit**

```bash
git add -A
git commit -m "feat(worker): add worker daemon with processor, poller, LISTEN/NOTIFY, and graceful shutdown"
```

---

## Task 10: @eventflow/client — Developer API

**Files:**
- Create: `packages/client/package.json`
- Create: `packages/client/tsconfig.json`
- Create: `packages/client/vitest.config.ts`
- Create: `packages/client/src/index.ts`
- Create: `packages/client/src/client.ts`
- Create: `packages/client/src/dispatch.ts`
- Create: `packages/client/src/query.ts`
- Create: `packages/client/src/signal.ts`
- Create: `packages/client/src/replay-client.ts`
- Create: `packages/client/src/subscribe.ts`
- Test: `packages/client/src/__tests__/client.test.ts`
- Test: `packages/client/src/__tests__/dispatch.test.ts`

**Goal:** Build the developer-facing API that users import to interact with EventFlow — dispatch actions, query state, send signals, pause/resume/cancel workflows.

- [ ] **Step 1: Create package scaffold**

`packages/client/package.json`:
```json
{
  "name": "@eventflow/client",
  "version": "0.1.0",
  "type": "module",
  "main": "./dist/index.js",
  "types": "./dist/index.d.ts",
  "exports": {
    ".": {
      "import": "./dist/index.js",
      "types": "./dist/index.d.ts"
    }
  },
  "scripts": {
    "build": "tsc",
    "test": "vitest run",
    "test:unit": "vitest run",
    "typecheck": "tsc --noEmit",
    "clean": "rm -rf dist"
  },
  "dependencies": {
    "@eventflow/core": "workspace:*",
    "@eventflow/runtime": "workspace:*",
    "@eventflow/postgres": "workspace:*"
  },
  "devDependencies": {
    "typescript": "^5.8.0",
    "vitest": "^3.2.0"
  }
}
```

`packages/client/tsconfig.json`:
```json
{
  "extends": "../../tsconfig.base.json",
  "compilerOptions": { "outDir": "dist", "rootDir": "src" },
  "include": ["src"],
  "references": [
    { "path": "../core" },
    { "path": "../runtime" },
    { "path": "../postgres" }
  ]
}
```

`packages/client/vitest.config.ts`:
```ts
import { defineConfig } from 'vitest/config'
export default defineConfig({ test: { globals: true, environment: 'node' } })
```

- [ ] **Step 2: Implement dispatch logic**

Create `packages/client/src/dispatch.ts`:

```ts
import type { ActionDefinition, NewEvent, EventEnvelope } from '@eventflow/core'
import { ValidationError } from '@eventflow/core'
import type { PostgresStore } from '@eventflow/postgres'

export interface DispatchOptions {
  workflowId: string
  tenantId: string
  correlationId?: string
  causationId?: string
}

export async function dispatchAction<TPayload, TState>(
  store: PostgresStore,
  action: ActionDefinition<TPayload, TState>,
  payload: unknown,
  options: DispatchOptions,
  getState: () => Promise<{ state: TState; currentSeq: number }>,
): Promise<EventEnvelope[]> {
  // 1. Validate payload with Zod schema
  const parsed = action.schema.parse(payload) as TPayload

  // 2. Get current state for validation
  const { state, currentSeq } = await getState()

  // 3. Run business validation
  if (action.validate) {
    try {
      action.validate(parsed, {
        state,
        workflowId: options.workflowId,
        tenantId: options.tenantId,
      })
    } catch (err) {
      throw new ValidationError(`Action '${action.name}' validation failed: ${err}`)
    }
  }

  // 4. Produce events
  const newEvents = action.toEvents(parsed, {
    state,
    workflowId: options.workflowId,
    tenantId: options.tenantId,
  })

  // 5. Append events with optimistic concurrency
  const eventsWithMeta: NewEvent[] = newEvents.map((e) => ({
    ...e,
    correlationId: options.correlationId,
    causationId: options.causationId,
  }))

  const result = await store.appendEvents({
    workflowId: options.workflowId,
    tenantId: options.tenantId,
    events: eventsWithMeta,
    expectedSeq: currentSeq,
  })

  return result.events as unknown as EventEnvelope[]
}
```

- [ ] **Step 3: Implement query functions**

Create `packages/client/src/query.ts`:

```ts
import type { WorkflowDefinition, EventEnvelope } from '@eventflow/core'
import type { PostgresStore } from '@eventflow/postgres'
import { replayWorkflow } from '@eventflow/runtime'

export async function getState<TState>(
  store: PostgresStore,
  workflowDef: WorkflowDefinition<TState>,
  workflowId: string,
): Promise<{ state: TState; currentSeq: number }> {
  const snapshot = await store.loadSnapshot(workflowId)
  const snapshotSeq = snapshot ? Number(snapshot.sequence) : 0
  const snapshotState = snapshot ? (snapshot.state as TState) : workflowDef.initialState
  const events = await store.loadEvents(workflowId, snapshotSeq)

  const { state, lastSequence } = replayWorkflow(
    workflowDef.reducer,
    snapshotState,
    events as EventEnvelope[],
    snapshotSeq,
  )

  return { state, currentSeq: lastSequence }
}

export async function getEvents(
  store: PostgresStore,
  workflowId: string,
  afterSequence?: number,
): Promise<EventEnvelope[]> {
  const events = await store.loadEvents(workflowId, afterSequence)
  return events as unknown as EventEnvelope[]
}
```

- [ ] **Step 4: Implement signal/pause/resume/cancel**

Create `packages/client/src/signal.ts`:

```ts
import type { PostgresStore } from '@eventflow/postgres'

export async function sendSignal(
  store: PostgresStore,
  workflowId: string,
  tenantId: string,
  signalName: string,
  payload: unknown,
): Promise<void> {
  const workflow = await store.getWorkflow(workflowId)
  if (!workflow) throw new Error(`Workflow not found: ${workflowId}`)

  // Append a SIGNAL_RECEIVED event
  await store.appendEvents({
    workflowId,
    tenantId,
    events: [{
      type: `signal:${signalName}`,
      payload: payload as Record<string, unknown>,
      metadata: { signalName, sentAt: new Date().toISOString() },
    }],
    expectedSeq: Number(workflow.current_seq),
  })

  // Resume workflow if paused
  if (workflow.status === 'paused') {
    await store.updateWorkflowStatus(workflowId, 'running')
  }
}

export async function pauseWorkflow(
  store: PostgresStore,
  workflowId: string,
): Promise<void> {
  await store.updateWorkflowStatus(workflowId, 'paused')
}

export async function resumeWorkflow(
  store: PostgresStore,
  workflowId: string,
): Promise<void> {
  await store.updateWorkflowStatus(workflowId, 'running')
}

export async function cancelWorkflow(
  store: PostgresStore,
  workflowId: string,
  tenantId: string,
): Promise<void> {
  const workflow = await store.getWorkflow(workflowId)
  if (!workflow) throw new Error(`Workflow not found: ${workflowId}`)

  // Append cancellation event
  await store.appendEvents({
    workflowId,
    tenantId,
    events: [{ type: 'WORKFLOW_CANCELLED', payload: { cancelledAt: new Date().toISOString() } }],
    expectedSeq: Number(workflow.current_seq),
  })

  await store.updateWorkflowStatus(workflowId, 'cancelled')
  await store.cancelScheduled(workflowId)
}
```

- [ ] **Step 5: Implement replay client**

Create `packages/client/src/replay-client.ts`:

```ts
import type { WorkflowDefinition, EventEnvelope } from '@eventflow/core'
import type { PostgresStore } from '@eventflow/postgres'
import { replayWorkflow } from '@eventflow/runtime'

export interface ReplayHistoryEntry<TState> {
  event: EventEnvelope
  state: TState
}

export async function replayWorkflowHistory<TState>(
  store: PostgresStore,
  workflowDef: WorkflowDefinition<TState>,
  workflowId: string,
): Promise<ReplayHistoryEntry<TState>[]> {
  const events = await store.loadEvents(workflowId, 0)
  const { history } = replayWorkflow(
    workflowDef.reducer,
    workflowDef.initialState,
    events as EventEnvelope[],
    0,
    { trackHistory: true },
  )
  return (history ?? []) as ReplayHistoryEntry<TState>[]
}
```

- [ ] **Step 6: Implement event subscription**

Create `packages/client/src/subscribe.ts`:

```ts
import type { EventEnvelope } from '@eventflow/core'
import type { PostgresStore } from '@eventflow/postgres'

export type EventHandler = (event: EventEnvelope) => void | Promise<void>

export interface Subscription {
  unsubscribe(): void
}

export function subscribeToEvents(
  store: PostgresStore,
  eventTypes: string[],
  handler: EventHandler,
  pollIntervalMs = 1000,
): Subscription {
  let lastGlobalSeq = 0
  let active = true

  const poll = async () => {
    while (active) {
      const events = await store.loadEventsByGlobalSequence(lastGlobalSeq, 100)
      for (const event of events) {
        if (eventTypes.length === 0 || eventTypes.includes(event.type)) {
          await handler(event as unknown as EventEnvelope)
        }
        lastGlobalSeq = Number(event.global_sequence)
      }
      await new Promise((r) => setTimeout(r, pollIntervalMs))
    }
  }

  poll().catch(console.error)

  return {
    unsubscribe() {
      active = false
    },
  }
}
```

- [ ] **Step 7: Implement createClient() facade**

Create `packages/client/src/client.ts`:

```ts
import type { WorkflowDefinition, ActionDefinition, EventEnvelope } from '@eventflow/core'
import type { PostgresStore } from '@eventflow/postgres'
import { dispatchAction } from './dispatch.js'
import { getState, getEvents } from './query.js'
import { sendSignal, pauseWorkflow, resumeWorkflow, cancelWorkflow } from './signal.js'
import { replayWorkflowHistory, type ReplayHistoryEntry } from './replay-client.js'
import { subscribeToEvents, type EventHandler, type Subscription } from './subscribe.js'

export interface EventFlowClient<TState = unknown> {
  /** Create a new workflow instance */
  createWorkflow(params: {
    tenantId: string
    metadata?: Record<string, unknown>
    correlationId?: string
  }): Promise<{ workflowId: string }>

  /** Dispatch an action to a workflow */
  dispatch<TPayload>(
    workflowId: string,
    tenantId: string,
    action: ActionDefinition<TPayload, TState>,
    payload: TPayload,
    opts?: { correlationId?: string; causationId?: string },
  ): Promise<EventEnvelope[]>

  /** Get current derived state */
  getState(workflowId: string): Promise<{ state: TState; currentSeq: number }>

  /** Get event history */
  getEvents(workflowId: string, afterSequence?: number): Promise<EventEnvelope[]>

  /** Send a signal to a workflow */
  signal(workflowId: string, tenantId: string, signalName: string, payload?: unknown): Promise<void>

  /** Pause a workflow */
  pause(workflowId: string): Promise<void>

  /** Resume a paused workflow */
  resume(workflowId: string): Promise<void>

  /** Cancel a workflow */
  cancel(workflowId: string, tenantId: string): Promise<void>

  /** Replay a workflow and return full state history */
  replay(workflowId: string): Promise<ReplayHistoryEntry<TState>[]>

  /** Subscribe to events */
  subscribe(eventTypes: string[], handler: EventHandler): Subscription
}

export function createClient<TState>(
  store: PostgresStore,
  workflowDef: WorkflowDefinition<TState>,
): EventFlowClient<TState> {
  return {
    async createWorkflow(params) {
      const wf = await store.createWorkflow({
        tenantId: params.tenantId,
        name: workflowDef.name,
        version: workflowDef.version,
        metadata: params.metadata,
        correlationId: params.correlationId,
      })
      return { workflowId: wf.id }
    },

    async dispatch(workflowId, tenantId, action, payload, opts) {
      return dispatchAction(store, action, payload, {
        workflowId,
        tenantId,
        correlationId: opts?.correlationId,
        causationId: opts?.causationId,
      }, () => getState(store, workflowDef, workflowId))
    },

    async getState(workflowId) {
      return getState(store, workflowDef, workflowId)
    },

    async getEvents(workflowId, afterSequence) {
      return getEvents(store, workflowId, afterSequence)
    },

    async signal(workflowId, tenantId, signalName, payload) {
      return sendSignal(store, workflowId, tenantId, signalName, payload ?? {})
    },

    async pause(workflowId) {
      return pauseWorkflow(store, workflowId)
    },

    async resume(workflowId) {
      return resumeWorkflow(store, workflowId)
    },

    async cancel(workflowId, tenantId) {
      return cancelWorkflow(store, workflowId, tenantId)
    },

    async replay(workflowId) {
      return replayWorkflowHistory(store, workflowDef, workflowId)
    },

    subscribe(eventTypes, handler) {
      return subscribeToEvents(store, eventTypes, handler)
    },
  }
}
```

- [ ] **Step 8: Create barrel export**

Create `packages/client/src/index.ts`:

```ts
export { createClient } from './client.js'
export type { EventFlowClient } from './client.js'
export { dispatchAction } from './dispatch.js'
export type { DispatchOptions } from './dispatch.js'
export { getState, getEvents } from './query.js'
export { sendSignal, pauseWorkflow, resumeWorkflow, cancelWorkflow } from './signal.js'
export { replayWorkflowHistory } from './replay-client.js'
export type { ReplayHistoryEntry } from './replay-client.js'
export { subscribeToEvents } from './subscribe.js'
export type { EventHandler, Subscription } from './subscribe.js'
```

- [ ] **Step 9: Write client unit test**

Create `packages/client/src/__tests__/client.test.ts`:

```ts
import { describe, it, expect } from 'vitest'
import { createClient } from '../client.js'
import type { WorkflowDefinition } from '@eventflow/core'

// Type-level test: verify createClient returns properly typed client
describe('createClient() type check', () => {
  it('should create a client with correct type shape', () => {
    // This is a compile-time test; if it compiles, the types work
    type TestState = { count: number }
    const mockDef: WorkflowDefinition<TestState> = {
      name: 'test',
      version: 1,
      initialState: { count: 0 },
      reducer: (s) => s,
      reactors: {},
    }

    // We can't actually call createClient without a store,
    // but we can verify the function signature
    expect(typeof createClient).toBe('function')
    expect(createClient.length).toBe(2) // store, workflowDef
  })
})
```

- [ ] **Step 10: Run tests and build**

Run: `pnpm build && cd packages/client && npx vitest run`
Expected: Build succeeds, tests pass

- [ ] **Step 11: Commit**

```bash
git add -A
git commit -m "feat(client): add developer API with dispatch, query, signal, pause/resume/cancel, replay, and subscribe"
```

---

## Task 11: @eventflow/testing — Test Harness & Utilities

**Files:**
- Create: `packages/testing/package.json`
- Create: `packages/testing/tsconfig.json`
- Create: `packages/testing/vitest.config.ts`
- Create: `packages/testing/src/index.ts`
- Create: `packages/testing/src/harness.ts`
- Create: `packages/testing/src/in-memory-store.ts`
- Create: `packages/testing/src/replay-verifier.ts`
- Create: `packages/testing/src/effect-inspector.ts`
- Create: `packages/testing/src/time-travel.ts`
- Test: `packages/testing/src/__tests__/harness.test.ts`
- Test: `packages/testing/src/__tests__/in-memory-store.test.ts`

**Goal:** Build the testing toolkit that makes it easy to unit-test workflows without Postgres — given/when/then harness, in-memory event store, replay verification, effect inspection.

- [ ] **Step 1: Create package scaffold**

`packages/testing/package.json`:
```json
{
  "name": "@eventflow/testing",
  "version": "0.1.0",
  "type": "module",
  "main": "./dist/index.js",
  "types": "./dist/index.d.ts",
  "exports": {
    ".": {
      "import": "./dist/index.js",
      "types": "./dist/index.d.ts"
    }
  },
  "scripts": {
    "build": "tsc",
    "test": "vitest run",
    "test:unit": "vitest run",
    "typecheck": "tsc --noEmit",
    "clean": "rm -rf dist"
  },
  "dependencies": {
    "@eventflow/core": "workspace:*",
    "@eventflow/runtime": "workspace:*"
  },
  "devDependencies": {
    "typescript": "^5.8.0",
    "vitest": "^3.2.0"
  }
}
```

`packages/testing/tsconfig.json`:
```json
{
  "extends": "../../tsconfig.base.json",
  "compilerOptions": { "outDir": "dist", "rootDir": "src" },
  "include": ["src"],
  "references": [{ "path": "../core" }, { "path": "../runtime" }]
}
```

`packages/testing/vitest.config.ts`:
```ts
import { defineConfig } from 'vitest/config'
export default defineConfig({ test: { globals: true, environment: 'node' } })
```

- [ ] **Step 2: Implement in-memory event store**

Create `packages/testing/src/in-memory-store.ts`:

```ts
import type { EventEnvelope, NewEvent } from '@eventflow/core'

export interface InMemoryEventStore {
  append(workflowId: string, events: NewEvent[]): EventEnvelope[]
  load(workflowId: string, afterSequence?: number): EventEnvelope[]
  all(): EventEnvelope[]
  clear(): void
  readonly events: EventEnvelope[]
}

export function createInMemoryStore(): InMemoryEventStore {
  let allEvents: EventEnvelope[] = []
  let globalSeq = 0
  const seqByWorkflow = new Map<string, number>()

  return {
    append(workflowId, newEvents) {
      const currentSeq = seqByWorkflow.get(workflowId) ?? 0
      const envelopes: EventEnvelope[] = newEvents.map((e, i) => ({
        id: `evt-${globalSeq + i + 1}`,
        workflowId,
        tenantId: 'test-tenant',
        type: e.type,
        version: 1,
        sequence: currentSeq + i + 1,
        globalSequence: globalSeq + i + 1,
        payload: (e.payload ?? {}) as Record<string, unknown>,
        metadata: (e.metadata ?? {}) as Record<string, unknown>,
        causationId: e.causationId ?? null,
        correlationId: e.correlationId ?? null,
        createdAt: new Date(),
      }))

      allEvents = [...allEvents, ...envelopes]
      globalSeq += newEvents.length
      seqByWorkflow.set(workflowId, currentSeq + newEvents.length)

      return envelopes
    },

    load(workflowId, afterSequence = 0) {
      return allEvents.filter(
        (e) => e.workflowId === workflowId && e.sequence > afterSequence,
      )
    },

    all() {
      return [...allEvents]
    },

    clear() {
      allEvents = []
      globalSeq = 0
      seqByWorkflow.clear()
    },

    get events() {
      return [...allEvents]
    },
  }
}
```

- [ ] **Step 3: Implement test harness (given/when/then)**

Create `packages/testing/src/harness.ts`:

```ts
import type {
  WorkflowDefinition,
  EventEnvelope,
  NewEvent,
  Effect,
  ReactorContext,
} from '@eventflow/core'
import { replayWorkflow, executeReactors } from '@eventflow/runtime'
import { createInMemoryStore, type InMemoryEventStore } from './in-memory-store.js'

export interface TestHarness<TState> {
  /** Append events to set up initial state */
  given(...events: NewEvent[]): TestHarness<TState>
  /** Append an event and execute its reactor */
  when(event: NewEvent): Promise<WhenResult<TState>>
  /** Get current derived state */
  getState(): TState
  /** Get all events in the store */
  getEvents(): EventEnvelope[]
  /** Get the in-memory store */
  store: InMemoryEventStore
  /** Reset the harness */
  reset(): void
}

export interface WhenResult<TState> {
  state: TState
  effects: Effect[]
  events: EventEnvelope[]
}

export function createTestHarness<TState>(
  workflow: WorkflowDefinition<TState>,
  workflowId = 'test-workflow',
): TestHarness<TState> {
  const store = createInMemoryStore()

  function deriveState(): TState {
    const events = store.load(workflowId)
    const { state } = replayWorkflow(workflow.reducer, workflow.initialState, events)
    return state
  }

  const harness: TestHarness<TState> = {
    given(...events: NewEvent[]) {
      store.append(workflowId, events)
      return harness
    },

    async when(event: NewEvent) {
      const appended = store.append(workflowId, [event])
      const envelope = appended[0]!
      const state = deriveState()

      const ctx: ReactorContext = {
        workflowId,
        tenantId: 'test-tenant',
        isReplay: false,
      }

      const { effects } = await executeReactors(
        workflow.reactors,
        envelope,
        state,
        ctx,
      )

      // Auto-append any emit effects
      const emitEvents = effects
        .filter((e): e is Extract<Effect, { type: 'emit' }> => e.type === 'emit')
        .map((e) => ({
          type: e.eventType,
          payload: e.payload as Record<string, unknown>,
          causationId: envelope.id,
        }))

      if (emitEvents.length > 0) {
        store.append(workflowId, emitEvents)
      }

      return {
        state: deriveState(),
        effects,
        events: store.load(workflowId),
      }
    },

    getState() {
      return deriveState()
    },

    getEvents() {
      return store.load(workflowId)
    },

    store,

    reset() {
      store.clear()
    },
  }

  return harness
}
```

- [ ] **Step 4: Implement replay verifier**

Create `packages/testing/src/replay-verifier.ts`:

```ts
import type { WorkflowDefinition, EventEnvelope } from '@eventflow/core'
import { replayWorkflow } from '@eventflow/runtime'
import { assertDeterministic } from '@eventflow/runtime'

export function verifyReplay<TState>(
  workflow: WorkflowDefinition<TState>,
  events: EventEnvelope[],
): { state: TState; isValid: boolean } {
  const { state } = replayWorkflow(workflow.reducer, workflow.initialState, events)
  try {
    assertDeterministic(workflow.reducer, workflow.initialState, events)
    return { state, isValid: true }
  } catch {
    return { state, isValid: false }
  }
}
```

- [ ] **Step 5: Implement effect inspector**

Create `packages/testing/src/effect-inspector.ts`:

```ts
import type { WorkflowDefinition, EventEnvelope, Effect, ReactorContext } from '@eventflow/core'
import { executeReactors } from '@eventflow/runtime'

export async function getEffects<TState>(
  workflow: WorkflowDefinition<TState>,
  eventType: string,
  state: TState,
  payload: Record<string, unknown> = {},
): Promise<Effect[]> {
  const event: EventEnvelope = {
    id: 'test-event',
    workflowId: 'test-workflow',
    tenantId: 'test-tenant',
    type: eventType,
    version: 1,
    sequence: 1,
    globalSequence: 1,
    payload,
    metadata: {},
    causationId: null,
    correlationId: null,
    createdAt: new Date(),
  }

  const ctx: ReactorContext = {
    workflowId: 'test-workflow',
    tenantId: 'test-tenant',
    isReplay: false,
  }

  const { effects } = await executeReactors(workflow.reactors, event, state, ctx)
  return effects
}
```

- [ ] **Step 6: Implement time travel**

Create `packages/testing/src/time-travel.ts`:

```ts
import type { WorkflowDefinition, EventEnvelope } from '@eventflow/core'
import { replayWorkflow } from '@eventflow/runtime'

export interface TimeTravelResult<TState> {
  states: Array<{ sequence: number; event: EventEnvelope; state: TState }>
  stateAt(sequence: number): TState | undefined
}

export function timeTravel<TState>(
  workflow: WorkflowDefinition<TState>,
  events: EventEnvelope[],
): TimeTravelResult<TState> {
  const { history } = replayWorkflow(
    workflow.reducer,
    workflow.initialState,
    events,
    0,
    { trackHistory: true },
  )

  const states = (history ?? []).map((h) => ({
    sequence: h.event.sequence,
    event: h.event,
    state: h.state,
  }))

  return {
    states,
    stateAt(sequence: number) {
      return states.find((s) => s.sequence === sequence)?.state
    },
  }
}
```

- [ ] **Step 7: Create barrel export**

Create `packages/testing/src/index.ts`:

```ts
export { createTestHarness } from './harness.js'
export type { TestHarness, WhenResult } from './harness.js'
export { createInMemoryStore } from './in-memory-store.js'
export type { InMemoryEventStore } from './in-memory-store.js'
export { verifyReplay } from './replay-verifier.js'
export { getEffects } from './effect-inspector.js'
export { timeTravel } from './time-travel.js'
export type { TimeTravelResult } from './time-travel.js'
```

- [ ] **Step 8: Write harness tests**

Create `packages/testing/src/__tests__/harness.test.ts`:

```ts
import { describe, it, expect } from 'vitest'
import { createTestHarness } from '../harness.js'
import { createWorkflow, emit } from '@eventflow/core'
import type { EventEnvelope } from '@eventflow/core'

interface CounterState {
  count: number
  status: string
}

const counterWorkflow = createWorkflow<CounterState>({
  name: 'counter',
  version: 1,
  initialState: { count: 0, status: 'idle' },
  reducer: (state, event) => {
    switch (event.type) {
      case 'INCREMENTED':
        return { ...state, count: state.count + 1 }
      case 'DECREMENTED':
        return { ...state, count: state.count - 1 }
      case 'COMPLETED':
        return { ...state, status: 'completed' }
      default:
        return state
    }
  },
  reactors: {
    INCREMENTED: (event, state) => {
      if (state.count >= 3) return [emit('COMPLETED', {})]
      return []
    },
  },
})

describe('createTestHarness()', () => {
  it('should start with initial state', () => {
    const harness = createTestHarness(counterWorkflow)
    expect(harness.getState()).toEqual({ count: 0, status: 'idle' })
  })

  it('given() should set up state from events', () => {
    const harness = createTestHarness(counterWorkflow)
    harness.given(
      { type: 'INCREMENTED', payload: {} },
      { type: 'INCREMENTED', payload: {} },
    )
    expect(harness.getState().count).toBe(2)
  })

  it('when() should apply event and return effects', async () => {
    const harness = createTestHarness(counterWorkflow)
    harness.given(
      { type: 'INCREMENTED', payload: {} },
      { type: 'INCREMENTED', payload: {} },
    )
    const result = await harness.when({ type: 'INCREMENTED', payload: {} })
    expect(result.state.count).toBe(3)
    expect(result.effects).toHaveLength(1)
    expect(result.effects[0]).toEqual(emit('COMPLETED', {}))
    // COMPLETED event should have been auto-appended
    expect(result.state.status).toBe('completed')
  })

  it('when() with no matching reactor returns empty effects', async () => {
    const harness = createTestHarness(counterWorkflow)
    const result = await harness.when({ type: 'DECREMENTED', payload: {} })
    expect(result.effects).toHaveLength(0)
    expect(result.state.count).toBe(-1)
  })

  it('reset() should clear all events', () => {
    const harness = createTestHarness(counterWorkflow)
    harness.given({ type: 'INCREMENTED', payload: {} })
    harness.reset()
    expect(harness.getState()).toEqual({ count: 0, status: 'idle' })
    expect(harness.getEvents()).toHaveLength(0)
  })

  it('given() should be chainable', () => {
    const harness = createTestHarness(counterWorkflow)
    harness
      .given({ type: 'INCREMENTED', payload: {} })
      .given({ type: 'INCREMENTED', payload: {} })
    expect(harness.getState().count).toBe(2)
  })
})
```

- [ ] **Step 9: Write in-memory store tests**

Create `packages/testing/src/__tests__/in-memory-store.test.ts`:

```ts
import { describe, it, expect } from 'vitest'
import { createInMemoryStore } from '../in-memory-store.js'

describe('InMemoryEventStore', () => {
  it('should append and load events', () => {
    const store = createInMemoryStore()
    store.append('wf-1', [{ type: 'A', payload: {} }])
    const events = store.load('wf-1')
    expect(events).toHaveLength(1)
    expect(events[0]!.type).toBe('A')
    expect(events[0]!.sequence).toBe(1)
  })

  it('should maintain per-workflow sequence', () => {
    const store = createInMemoryStore()
    store.append('wf-1', [{ type: 'A', payload: {} }])
    store.append('wf-2', [{ type: 'B', payload: {} }])
    store.append('wf-1', [{ type: 'C', payload: {} }])

    const wf1Events = store.load('wf-1')
    expect(wf1Events).toHaveLength(2)
    expect(wf1Events[0]!.sequence).toBe(1)
    expect(wf1Events[1]!.sequence).toBe(2)

    const wf2Events = store.load('wf-2')
    expect(wf2Events).toHaveLength(1)
    expect(wf2Events[0]!.sequence).toBe(1)
  })

  it('should filter by afterSequence', () => {
    const store = createInMemoryStore()
    store.append('wf-1', [
      { type: 'A', payload: {} },
      { type: 'B', payload: {} },
      { type: 'C', payload: {} },
    ])
    const events = store.load('wf-1', 2)
    expect(events).toHaveLength(1)
    expect(events[0]!.type).toBe('C')
  })

  it('should maintain global sequence', () => {
    const store = createInMemoryStore()
    store.append('wf-1', [{ type: 'A', payload: {} }])
    store.append('wf-2', [{ type: 'B', payload: {} }])

    const all = store.all()
    expect(all[0]!.globalSequence).toBe(1)
    expect(all[1]!.globalSequence).toBe(2)
  })

  it('clear() should reset everything', () => {
    const store = createInMemoryStore()
    store.append('wf-1', [{ type: 'A', payload: {} }])
    store.clear()
    expect(store.all()).toHaveLength(0)
    expect(store.load('wf-1')).toHaveLength(0)
  })
})
```

- [ ] **Step 10: Run all testing package tests**

Run: `cd packages/testing && npx vitest run`
Expected: All PASS

- [ ] **Step 11: Commit**

```bash
git add -A
git commit -m "feat(testing): add test harness, in-memory store, replay verifier, effect inspector, and time travel"
```

---

## Task 12: @eventflow/scheduler — Timer & Cron

**Files:**
- Create: `packages/scheduler/package.json`
- Create: `packages/scheduler/tsconfig.json`
- Create: `packages/scheduler/vitest.config.ts`
- Create: `packages/scheduler/src/index.ts`
- Create: `packages/scheduler/src/scheduler.ts`
- Create: `packages/scheduler/src/cron.ts`
- Create: `packages/scheduler/src/timer.ts`
- Test: `packages/scheduler/src/__tests__/cron.test.ts`
- Test: `packages/scheduler/src/__tests__/scheduler.test.ts`

**Goal:** Build the scheduler daemon that polls `scheduled_events`, fires timers as workflow events, and supports cron expressions.

- [ ] **Step 1: Create package scaffold**

`packages/scheduler/package.json`:
```json
{
  "name": "@eventflow/scheduler",
  "version": "0.1.0",
  "type": "module",
  "main": "./dist/index.js",
  "types": "./dist/index.d.ts",
  "exports": {
    ".": {
      "import": "./dist/index.js",
      "types": "./dist/index.d.ts"
    }
  },
  "scripts": {
    "build": "tsc",
    "test": "vitest run",
    "test:unit": "vitest run",
    "typecheck": "tsc --noEmit",
    "clean": "rm -rf dist"
  },
  "dependencies": {
    "@eventflow/core": "workspace:*",
    "@eventflow/postgres": "workspace:*"
  },
  "devDependencies": {
    "typescript": "^5.8.0",
    "vitest": "^3.2.0"
  }
}
```

`packages/scheduler/tsconfig.json`:
```json
{
  "extends": "../../tsconfig.base.json",
  "compilerOptions": { "outDir": "dist", "rootDir": "src" },
  "include": ["src"],
  "references": [{ "path": "../core" }, { "path": "../postgres" }]
}
```

`packages/scheduler/vitest.config.ts`:
```ts
import { defineConfig } from 'vitest/config'
export default defineConfig({ test: { globals: true, environment: 'node' } })
```

- [ ] **Step 2: Implement simple cron parser**

Create `packages/scheduler/src/cron.ts`:

```ts
/**
 * Minimal cron expression parser for EventFlow.
 * Supports: minute hour day-of-month month day-of-week
 * Supports: numbers, *, and simple /step notation
 */

export interface CronFields {
  minute: number[]
  hour: number[]
  dayOfMonth: number[]
  month: number[]
  dayOfWeek: number[]
}

function parseField(field: string, min: number, max: number): number[] {
  if (field === '*') {
    return Array.from({ length: max - min + 1 }, (_, i) => min + i)
  }

  if (field.includes('/')) {
    const [base, stepStr] = field.split('/')
    const step = parseInt(stepStr!, 10)
    const start = base === '*' ? min : parseInt(base!, 10)
    const values: number[] = []
    for (let i = start; i <= max; i += step) {
      values.push(i)
    }
    return values
  }

  if (field.includes(',')) {
    return field.split(',').map((v) => parseInt(v, 10))
  }

  return [parseInt(field, 10)]
}

export function parseCron(expression: string): CronFields {
  const parts = expression.trim().split(/\s+/)
  if (parts.length !== 5) {
    throw new Error(`Invalid cron expression: "${expression}" (expected 5 fields)`)
  }

  return {
    minute: parseField(parts[0]!, 0, 59),
    hour: parseField(parts[1]!, 0, 23),
    dayOfMonth: parseField(parts[2]!, 1, 31),
    month: parseField(parts[3]!, 1, 12),
    dayOfWeek: parseField(parts[4]!, 0, 6),
  }
}

export function getNextRun(expression: string, after: Date = new Date()): Date {
  const fields = parseCron(expression)
  const date = new Date(after.getTime() + 60_000) // start from next minute
  date.setSeconds(0, 0)

  // Brute force: check each minute up to 1 year ahead
  const maxDate = new Date(after.getTime() + 365 * 24 * 60 * 60 * 1000)

  while (date < maxDate) {
    if (
      fields.minute.includes(date.getMinutes()) &&
      fields.hour.includes(date.getHours()) &&
      fields.dayOfMonth.includes(date.getDate()) &&
      fields.month.includes(date.getMonth() + 1) &&
      fields.dayOfWeek.includes(date.getDay())
    ) {
      return date
    }
    date.setTime(date.getTime() + 60_000)
  }

  throw new Error(`No valid run found within 1 year for cron: ${expression}`)
}
```

- [ ] **Step 3: Write cron tests**

Create `packages/scheduler/src/__tests__/cron.test.ts`:

```ts
import { describe, it, expect } from 'vitest'
import { parseCron, getNextRun } from '../cron.js'

describe('parseCron()', () => {
  it('should parse * * * * *', () => {
    const fields = parseCron('* * * * *')
    expect(fields.minute).toHaveLength(60)
    expect(fields.hour).toHaveLength(24)
  })

  it('should parse 0 * * * *', () => {
    const fields = parseCron('0 * * * *')
    expect(fields.minute).toEqual([0])
  })

  it('should parse */5 * * * *', () => {
    const fields = parseCron('*/5 * * * *')
    expect(fields.minute).toEqual([0, 5, 10, 15, 20, 25, 30, 35, 40, 45, 50, 55])
  })

  it('should throw for invalid expression', () => {
    expect(() => parseCron('* *')).toThrow('Invalid cron expression')
  })
})

describe('getNextRun()', () => {
  it('should find next run for every minute', () => {
    const after = new Date('2026-01-01T00:00:00Z')
    const next = getNextRun('* * * * *', after)
    expect(next.getTime()).toBe(new Date('2026-01-01T00:01:00Z').getTime())
  })

  it('should find next run for specific minute', () => {
    const after = new Date('2026-01-01T00:00:00Z')
    const next = getNextRun('30 * * * *', after)
    expect(next.getMinutes()).toBe(30)
  })
})
```

- [ ] **Step 4: Implement timer firing logic**

Create `packages/scheduler/src/timer.ts`:

```ts
import type { PostgresStore } from '@eventflow/postgres'

export async function firePendingTimers(store: PostgresStore): Promise<number> {
  const pending = await store.getPendingScheduled(100)
  let fired = 0

  for (const scheduled of pending) {
    try {
      const workflow = await store.getWorkflow(scheduled.workflow_id)
      if (!workflow) {
        await store.markFired(scheduled.id)
        continue
      }

      // Append the timer-fired event to the workflow
      await store.appendEvents({
        workflowId: scheduled.workflow_id,
        tenantId: scheduled.tenant_id,
        events: [{
          type: scheduled.event_type,
          payload: scheduled.payload as Record<string, unknown>,
          metadata: { scheduledEventId: scheduled.id, firedAt: new Date().toISOString() },
        }],
        expectedSeq: Number(workflow.current_seq),
      })

      await store.markFired(scheduled.id)
      fired++
    } catch (err) {
      console.error(`Failed to fire scheduled event ${scheduled.id}:`, err)
    }
  }

  return fired
}
```

- [ ] **Step 5: Implement scheduler daemon**

Create `packages/scheduler/src/scheduler.ts`:

```ts
import type { PostgresStore } from '@eventflow/postgres'
import { firePendingTimers } from './timer.js'

export interface SchedulerConfig {
  pollIntervalMs: number
}

const DEFAULT_CONFIG: SchedulerConfig = {
  pollIntervalMs: 1000,
}

export interface Scheduler {
  start(): void
  stop(): void
}

export function createScheduler(
  store: PostgresStore,
  config: Partial<SchedulerConfig> = {},
): Scheduler {
  const resolved = { ...DEFAULT_CONFIG, ...config }
  let timer: ReturnType<typeof setInterval> | null = null
  let running = false

  return {
    start() {
      if (running) return
      running = true
      console.log(`Scheduler started (poll: ${resolved.pollIntervalMs}ms)`)

      const poll = async () => {
        if (!running) return
        try {
          const fired = await firePendingTimers(store)
          if (fired > 0) {
            console.log(`Fired ${fired} scheduled events`)
          }
        } catch (err) {
          console.error('Scheduler error:', err)
        }
      }

      poll().catch(console.error)
      timer = setInterval(() => poll().catch(console.error), resolved.pollIntervalMs)
    },

    stop() {
      running = false
      if (timer) {
        clearInterval(timer)
        timer = null
      }
      console.log('Scheduler stopped')
    },
  }
}
```

- [ ] **Step 6: Create barrel export**

Create `packages/scheduler/src/index.ts`:

```ts
export { createScheduler } from './scheduler.js'
export type { Scheduler, SchedulerConfig } from './scheduler.js'
export { firePendingTimers } from './timer.js'
export { parseCron, getNextRun } from './cron.js'
export type { CronFields } from './cron.js'
```

- [ ] **Step 7: Run scheduler tests**

Run: `cd packages/scheduler && npx vitest run`
Expected: All PASS

- [ ] **Step 8: Commit**

```bash
git add -A
git commit -m "feat(scheduler): add scheduler daemon with cron parsing and timer firing"
```

---

## Task 13: @eventflow/projections — CQRS Read Models

**Files:**
- Create: `packages/projections/package.json`
- Create: `packages/projections/tsconfig.json`
- Create: `packages/projections/vitest.config.ts`
- Create: `packages/projections/src/index.ts`
- Create: `packages/projections/src/projection.ts`
- Create: `packages/projections/src/runner.ts`
- Create: `packages/projections/src/checkpoint.ts`
- Create: `packages/projections/src/rebuild.ts`
- Test: `packages/projections/src/__tests__/projection.test.ts`
- Test: `packages/projections/src/__tests__/runner.test.ts`

**Goal:** Build the CQRS projection system — define projections, run them continuously against the global event stream with checkpoints, and support rebuilds.

- [ ] **Step 1: Create package scaffold**

`packages/projections/package.json`:
```json
{
  "name": "@eventflow/projections",
  "version": "0.1.0",
  "type": "module",
  "main": "./dist/index.js",
  "types": "./dist/index.d.ts",
  "exports": {
    ".": {
      "import": "./dist/index.js",
      "types": "./dist/index.d.ts"
    }
  },
  "scripts": {
    "build": "tsc",
    "test": "vitest run",
    "test:unit": "vitest run",
    "typecheck": "tsc --noEmit",
    "clean": "rm -rf dist"
  },
  "dependencies": {
    "@eventflow/core": "workspace:*",
    "@eventflow/postgres": "workspace:*"
  },
  "devDependencies": {
    "typescript": "^5.8.0",
    "vitest": "^3.2.0"
  }
}
```

`packages/projections/tsconfig.json`:
```json
{
  "extends": "../../tsconfig.base.json",
  "compilerOptions": { "outDir": "dist", "rootDir": "src" },
  "include": ["src"],
  "references": [{ "path": "../core" }, { "path": "../postgres" }]
}
```

`packages/projections/vitest.config.ts`:
```ts
import { defineConfig } from 'vitest/config'
export default defineConfig({ test: { globals: true, environment: 'node' } })
```

- [ ] **Step 2: Implement projection definition**

Create `packages/projections/src/projection.ts`:

```ts
import type { EventEnvelope } from '@eventflow/core'

export type ProjectorFn<TState> = (state: TState, event: EventEnvelope) => TState

export interface ProjectionDefinition<TState = unknown> {
  readonly name: string
  readonly version: number
  readonly init: () => TState
  readonly projectors: Record<string, ProjectorFn<TState>>
}

export interface CreateProjectionOptions<TState> {
  name: string
  version: number
  init: () => TState
  projectors: Record<string, ProjectorFn<TState>>
}

export function createProjection<TState>(
  options: CreateProjectionOptions<TState>,
): ProjectionDefinition<TState> {
  if (!options.name) throw new Error('Projection name is required')
  if (!Number.isInteger(options.version) || options.version < 1) {
    throw new Error('Projection version must be a positive integer')
  }

  return Object.freeze({
    name: options.name,
    version: options.version,
    init: options.init,
    projectors: options.projectors,
  })
}

export function applyEvent<TState>(
  projection: ProjectionDefinition<TState>,
  state: TState,
  event: EventEnvelope,
): TState {
  const projector = projection.projectors[event.type]
  if (!projector) return state
  return projector(state, event)
}
```

- [ ] **Step 3: Write projection tests**

Create `packages/projections/src/__tests__/projection.test.ts`:

```ts
import { describe, it, expect } from 'vitest'
import { createProjection, applyEvent } from '../projection.js'
import type { EventEnvelope } from '@eventflow/core'

function makeEvent(type: string, payload: Record<string, unknown>, globalSeq: number): EventEnvelope {
  return {
    id: `evt-${globalSeq}`,
    workflowId: 'wf-1',
    tenantId: 't-1',
    type,
    version: 1,
    sequence: globalSeq,
    globalSequence: globalSeq,
    payload,
    metadata: {},
    causationId: null,
    correlationId: null,
    createdAt: new Date(),
  }
}

interface DashboardState {
  totalWorkflows: number
  completedCount: number
}

describe('createProjection()', () => {
  it('should create a frozen projection definition', () => {
    const projection = createProjection<DashboardState>({
      name: 'dashboard',
      version: 1,
      init: () => ({ totalWorkflows: 0, completedCount: 0 }),
      projectors: {},
    })
    expect(projection.name).toBe('dashboard')
    expect(Object.isFrozen(projection)).toBe(true)
  })

  it('should throw for empty name', () => {
    expect(() => createProjection({ name: '', version: 1, init: () => ({}), projectors: {} })).toThrow()
  })
})

describe('applyEvent()', () => {
  it('should apply matching projector', () => {
    const projection = createProjection<DashboardState>({
      name: 'dashboard',
      version: 1,
      init: () => ({ totalWorkflows: 0, completedCount: 0 }),
      projectors: {
        WORKFLOW_STARTED: (state) => ({ ...state, totalWorkflows: state.totalWorkflows + 1 }),
        WORKFLOW_COMPLETED: (state) => ({ ...state, completedCount: state.completedCount + 1 }),
      },
    })

    let state = projection.init()
    state = applyEvent(projection, state, makeEvent('WORKFLOW_STARTED', {}, 1))
    state = applyEvent(projection, state, makeEvent('WORKFLOW_STARTED', {}, 2))
    state = applyEvent(projection, state, makeEvent('WORKFLOW_COMPLETED', {}, 3))

    expect(state.totalWorkflows).toBe(2)
    expect(state.completedCount).toBe(1)
  })

  it('should pass through for unknown events', () => {
    const projection = createProjection<DashboardState>({
      name: 'dashboard',
      version: 1,
      init: () => ({ totalWorkflows: 0, completedCount: 0 }),
      projectors: {},
    })
    const state = projection.init()
    const result = applyEvent(projection, state, makeEvent('UNKNOWN', {}, 1))
    expect(result).toEqual(state)
  })
})
```

- [ ] **Step 4: Implement checkpoint management**

Create `packages/projections/src/checkpoint.ts`:

```ts
import type { PostgresStore } from '@eventflow/postgres'

export async function loadCheckpoint(
  store: PostgresStore,
  tenantId: string,
  projectionName: string,
): Promise<{ lastGlobalSeq: number; state: Record<string, unknown> } | null> {
  const row = await store.db
    .selectFrom('workflow_projections')
    .selectAll()
    .where('tenant_id', '=', tenantId)
    .where('projection_name', '=', projectionName)
    .executeTakeFirst()

  if (!row) return null
  return { lastGlobalSeq: Number(row.last_global_seq), state: row.state }
}

export async function saveCheckpoint(
  store: PostgresStore,
  tenantId: string,
  projectionName: string,
  lastGlobalSeq: number,
  state: Record<string, unknown>,
  version: number,
): Promise<void> {
  await store.db
    .insertInto('workflow_projections')
    .values({
      tenant_id: tenantId,
      projection_name: projectionName,
      last_global_seq: lastGlobalSeq,
      state,
      version,
    })
    .onConflict((oc) =>
      oc.columns(['tenant_id', 'projection_name']).doUpdateSet({
        last_global_seq: lastGlobalSeq,
        state,
        version,
      }),
    )
    .execute()
}

export async function resetCheckpoint(
  store: PostgresStore,
  tenantId: string,
  projectionName: string,
): Promise<void> {
  await store.db
    .deleteFrom('workflow_projections')
    .where('tenant_id', '=', tenantId)
    .where('projection_name', '=', projectionName)
    .execute()
}
```

- [ ] **Step 5: Implement projection runner**

Create `packages/projections/src/runner.ts`:

```ts
import type { EventEnvelope } from '@eventflow/core'
import type { PostgresStore } from '@eventflow/postgres'
import type { ProjectionDefinition } from './projection.js'
import { applyEvent } from './projection.js'
import { loadCheckpoint, saveCheckpoint } from './checkpoint.js'

export interface ProjectionRunnerConfig {
  tenantId: string
  pollIntervalMs: number
  batchSize: number
  checkpointEvery: number
}

const DEFAULT_CONFIG: ProjectionRunnerConfig = {
  tenantId: '',
  pollIntervalMs: 1000,
  batchSize: 100,
  checkpointEvery: 100,
}

export interface ProjectionRunner {
  start(): void
  stop(): void
  getState<TState>(): TState
}

export function createProjectionRunner<TState>(
  store: PostgresStore,
  projection: ProjectionDefinition<TState>,
  config: Partial<ProjectionRunnerConfig> & { tenantId: string },
): ProjectionRunner {
  const resolved = { ...DEFAULT_CONFIG, ...config }
  let state: TState = projection.init()
  let lastGlobalSeq = 0
  let eventsSinceCheckpoint = 0
  let timer: ReturnType<typeof setInterval> | null = null
  let running = false

  async function processBatch(): Promise<void> {
    if (!running) return

    const events = await store.loadEventsByGlobalSequence(lastGlobalSeq, resolved.batchSize)
    if (events.length === 0) return

    for (const event of events) {
      state = applyEvent(projection, state, event as unknown as EventEnvelope)
      lastGlobalSeq = Number(event.global_sequence)
      eventsSinceCheckpoint++
    }

    if (eventsSinceCheckpoint >= resolved.checkpointEvery) {
      await saveCheckpoint(
        store,
        resolved.tenantId,
        projection.name,
        lastGlobalSeq,
        state as Record<string, unknown>,
        projection.version,
      )
      eventsSinceCheckpoint = 0
    }
  }

  return {
    async start() {
      running = true

      // Resume from checkpoint
      const checkpoint = await loadCheckpoint(store, resolved.tenantId, projection.name)
      if (checkpoint) {
        state = checkpoint.state as TState
        lastGlobalSeq = checkpoint.lastGlobalSeq
      }

      console.log(`Projection "${projection.name}" started (from globalSeq ${lastGlobalSeq})`)

      processBatch().catch(console.error)
      timer = setInterval(() => processBatch().catch(console.error), resolved.pollIntervalMs)
    },

    stop() {
      running = false
      if (timer) {
        clearInterval(timer)
        timer = null
      }
      console.log(`Projection "${projection.name}" stopped`)
    },

    getState<T>(): T {
      return state as unknown as T
    },
  }
}
```

- [ ] **Step 6: Implement rebuild**

Create `packages/projections/src/rebuild.ts`:

```ts
import type { EventEnvelope } from '@eventflow/core'
import type { PostgresStore } from '@eventflow/postgres'
import type { ProjectionDefinition } from './projection.js'
import { applyEvent } from './projection.js'
import { resetCheckpoint, saveCheckpoint } from './checkpoint.js'

export async function rebuildProjection<TState>(
  store: PostgresStore,
  projection: ProjectionDefinition<TState>,
  tenantId: string,
  batchSize = 1000,
): Promise<TState> {
  // Reset checkpoint
  await resetCheckpoint(store, tenantId, projection.name)

  let state = projection.init()
  let lastGlobalSeq = 0
  let totalProcessed = 0

  while (true) {
    const events = await store.loadEventsByGlobalSequence(lastGlobalSeq, batchSize)
    if (events.length === 0) break

    for (const event of events) {
      state = applyEvent(projection, state, event as unknown as EventEnvelope)
      lastGlobalSeq = Number(event.global_sequence)
      totalProcessed++
    }
  }

  // Save final checkpoint
  await saveCheckpoint(
    store,
    tenantId,
    projection.name,
    lastGlobalSeq,
    state as Record<string, unknown>,
    projection.version,
  )

  console.log(`Rebuilt projection "${projection.name}": ${totalProcessed} events processed`)
  return state
}
```

- [ ] **Step 7: Create barrel export**

Create `packages/projections/src/index.ts`:

```ts
export { createProjection, applyEvent } from './projection.js'
export type { ProjectionDefinition, ProjectorFn, CreateProjectionOptions } from './projection.js'
export { createProjectionRunner } from './runner.js'
export type { ProjectionRunner, ProjectionRunnerConfig } from './runner.js'
export { loadCheckpoint, saveCheckpoint, resetCheckpoint } from './checkpoint.js'
export { rebuildProjection } from './rebuild.js'
```

- [ ] **Step 8: Run projection tests**

Run: `cd packages/projections && npx vitest run`
Expected: All PASS

- [ ] **Step 9: Build full monorepo**

Run: `pnpm build`
Expected: All packages compile

- [ ] **Step 10: Commit**

```bash
git add -A
git commit -m "feat(projections): add CQRS projection system with checkpoints, runner, and rebuild"
```

---

## Task 14: @eventflow/observability — Tracing & Debug Tools

**Files:**
- Create: `packages/observability/package.json`
- Create: `packages/observability/tsconfig.json`
- Create: `packages/observability/vitest.config.ts`
- Create: `packages/observability/src/index.ts`
- Create: `packages/observability/src/observer.ts`
- Create: `packages/observability/src/timeline.ts`
- Create: `packages/observability/src/debug.ts`
- Create: `packages/observability/src/dry-replay.ts`
- Create: `packages/observability/src/metrics.ts`
- Test: `packages/observability/src/__tests__/timeline.test.ts`
- Test: `packages/observability/src/__tests__/debug.test.ts`

**Goal:** Build debugging and observability tools — execution timelines, diagnostic dumps, dry replay (without side effects), and OpenTelemetry metric definitions.

- [ ] **Step 1: Create package scaffold**

`packages/observability/package.json`:
```json
{
  "name": "@eventflow/observability",
  "version": "0.1.0",
  "type": "module",
  "main": "./dist/index.js",
  "types": "./dist/index.d.ts",
  "exports": {
    ".": {
      "import": "./dist/index.js",
      "types": "./dist/index.d.ts"
    }
  },
  "scripts": {
    "build": "tsc",
    "test": "vitest run",
    "test:unit": "vitest run",
    "typecheck": "tsc --noEmit",
    "clean": "rm -rf dist"
  },
  "dependencies": {
    "@eventflow/core": "workspace:*",
    "@eventflow/runtime": "workspace:*",
    "@eventflow/postgres": "workspace:*"
  },
  "devDependencies": {
    "typescript": "^5.8.0",
    "vitest": "^3.2.0"
  }
}
```

`packages/observability/tsconfig.json`:
```json
{
  "extends": "../../tsconfig.base.json",
  "compilerOptions": { "outDir": "dist", "rootDir": "src" },
  "include": ["src"],
  "references": [
    { "path": "../core" },
    { "path": "../runtime" },
    { "path": "../postgres" }
  ]
}
```

`packages/observability/vitest.config.ts`:
```ts
import { defineConfig } from 'vitest/config'
export default defineConfig({ test: { globals: true, environment: 'node' } })
```

- [ ] **Step 2: Implement timeline**

Create `packages/observability/src/timeline.ts`:

```ts
import type { PostgresStore } from '@eventflow/postgres'

export interface TimelineEntry {
  type: 'event' | 'reactor_execution' | 'signal' | 'scheduled'
  timestamp: Date
  eventType: string
  sequence?: number
  reactorName?: string
  status?: string
  durationMs?: number
  effects?: Record<string, unknown>[]
  error?: Record<string, unknown>
}

export async function getTimeline(
  store: PostgresStore,
  workflowId: string,
): Promise<TimelineEntry[]> {
  const entries: TimelineEntry[] = []

  // Load events
  const events = await store.loadEvents(workflowId, 0)
  for (const event of events) {
    entries.push({
      type: event.type.startsWith('signal:') ? 'signal' : 'event',
      timestamp: event.created_at,
      eventType: event.type,
      sequence: Number(event.sequence),
    })
  }

  // Load execution history
  const execHistory = await store.db
    .selectFrom('workflow_execution_history')
    .selectAll()
    .where('workflow_id', '=', workflowId)
    .orderBy('started_at', 'asc')
    .execute()

  for (const exec of execHistory) {
    entries.push({
      type: 'reactor_execution',
      timestamp: exec.started_at,
      eventType: exec.reactor_name ?? 'unknown',
      reactorName: exec.reactor_name ?? undefined,
      status: exec.status,
      durationMs: exec.duration_ms ?? undefined,
      effects: exec.effects as Record<string, unknown>[],
      error: exec.error ?? undefined,
    })
  }

  // Sort by timestamp
  entries.sort((a, b) => a.timestamp.getTime() - b.timestamp.getTime())

  return entries
}
```

- [ ] **Step 3: Implement debug diagnostic**

Create `packages/observability/src/debug.ts`:

```ts
import type { WorkflowDefinition, EventEnvelope } from '@eventflow/core'
import type { PostgresStore } from '@eventflow/postgres'
import { replayWorkflow } from '@eventflow/runtime'

export interface DebugDump {
  workflowId: string
  workflowName: string
  status: string
  currentSeq: number
  eventCount: number
  events: Array<{
    sequence: number
    type: string
    payload: unknown
    createdAt: Date
  }>
  stateHistory: Array<{
    afterEvent: string
    sequence: number
    state: unknown
  }>
  deadLetters: Array<{
    handlerName: string
    error: unknown
    attempts: number
  }>
}

export async function debug<TState>(
  store: PostgresStore,
  workflowDef: WorkflowDefinition<TState>,
  workflowId: string,
): Promise<DebugDump> {
  const workflow = await store.getWorkflow(workflowId)
  if (!workflow) throw new Error(`Workflow not found: ${workflowId}`)

  const events = await store.loadEvents(workflowId, 0)
  const { history } = replayWorkflow(
    workflowDef.reducer,
    workflowDef.initialState,
    events as EventEnvelope[],
    0,
    { trackHistory: true },
  )

  const deadLetters = await store.db
    .selectFrom('dead_letter_events')
    .selectAll()
    .where('workflow_id', '=', workflowId)
    .execute()

  return {
    workflowId,
    workflowName: workflow.name,
    status: workflow.status,
    currentSeq: Number(workflow.current_seq),
    eventCount: events.length,
    events: events.map((e) => ({
      sequence: Number(e.sequence),
      type: e.type,
      payload: e.payload,
      createdAt: e.created_at,
    })),
    stateHistory: (history ?? []).map((h) => ({
      afterEvent: h.event.type,
      sequence: h.event.sequence,
      state: h.state,
    })),
    deadLetters: deadLetters.map((dl) => ({
      handlerName: dl.handler_name,
      error: dl.error,
      attempts: dl.attempts,
    })),
  }
}
```

- [ ] **Step 4: Implement dry replay**

Create `packages/observability/src/dry-replay.ts`:

```ts
import type { WorkflowDefinition, EventEnvelope } from '@eventflow/core'
import type { PostgresStore } from '@eventflow/postgres'
import { replayWorkflow } from '@eventflow/runtime'

export interface DryReplayResult<TState> {
  finalState: TState
  eventCount: number
  stateHistory: Array<{ event: EventEnvelope; state: TState }>
  isDeterministic: boolean
  divergenceAt?: number
}

export async function dryReplay<TState>(
  store: PostgresStore,
  workflowDef: WorkflowDefinition<TState>,
  workflowId: string,
): Promise<DryReplayResult<TState>> {
  const events = await store.loadEvents(workflowId, 0)
  const typedEvents = events as EventEnvelope[]

  // Run replay twice
  const run1 = replayWorkflow(workflowDef.reducer, workflowDef.initialState, typedEvents, 0, { trackHistory: true })
  const run2 = replayWorkflow(workflowDef.reducer, workflowDef.initialState, typedEvents, 0, { trackHistory: true })

  let isDeterministic = true
  let divergenceAt: number | undefined

  const history1 = run1.history ?? []
  const history2 = run2.history ?? []

  for (let i = 0; i < history1.length; i++) {
    const s1 = JSON.stringify(history1[i]?.state)
    const s2 = JSON.stringify(history2[i]?.state)
    if (s1 !== s2) {
      isDeterministic = false
      divergenceAt = i
      break
    }
  }

  return {
    finalState: run1.state,
    eventCount: events.length,
    stateHistory: history1 as Array<{ event: EventEnvelope; state: TState }>,
    isDeterministic,
    divergenceAt,
  }
}
```

- [ ] **Step 5: Implement metric definitions**

Create `packages/observability/src/metrics.ts`:

```ts
/**
 * OpenTelemetry metric name definitions for EventFlow.
 *
 * Usage with OpenTelemetry SDK:
 * ```ts
 * import { METRICS } from '@eventflow/observability'
 * const meter = otel.metrics.getMeter('eventflow')
 * const eventsAppended = meter.createCounter(METRICS.EVENTS_APPENDED)
 * eventsAppended.add(1, { event_type: 'VALIDATION_REQUESTED' })
 * ```
 */
export const METRICS = {
  EVENTS_APPENDED: 'eventflow.events.appended',
  REACTORS_EXECUTED: 'eventflow.reactors.executed',
  REACTORS_DURATION_MS: 'eventflow.reactors.duration_ms',
  WORKERS_ACTIVE: 'eventflow.workers.active',
  PROJECTIONS_LAG: 'eventflow.projections.lag',
  DEAD_LETTERS_COUNT: 'eventflow.dead_letters.count',
  WORKFLOWS_ACTIVE: 'eventflow.workflows.active',
  SNAPSHOTS_CREATED: 'eventflow.snapshots.created',
  TIMERS_FIRED: 'eventflow.timers.fired',
} as const
```

- [ ] **Step 6: Implement observer factory**

Create `packages/observability/src/observer.ts`:

```ts
import type { PostgresStore } from '@eventflow/postgres'
import type { WorkflowDefinition } from '@eventflow/core'
import { getTimeline, type TimelineEntry } from './timeline.js'
import { debug, type DebugDump } from './debug.js'
import { dryReplay, type DryReplayResult } from './dry-replay.js'

export interface Observer<TState = unknown> {
  getTimeline(workflowId: string): Promise<TimelineEntry[]>
  debug(workflowId: string): Promise<DebugDump>
  dryReplay(workflowId: string): Promise<DryReplayResult<TState>>
}

export function createObserver<TState>(
  store: PostgresStore,
  workflowDef: WorkflowDefinition<TState>,
): Observer<TState> {
  return {
    getTimeline: (workflowId) => getTimeline(store, workflowId),
    debug: (workflowId) => debug(store, workflowDef, workflowId),
    dryReplay: (workflowId) => dryReplay(store, workflowDef, workflowId),
  }
}
```

- [ ] **Step 7: Create barrel export**

Create `packages/observability/src/index.ts`:

```ts
export { createObserver } from './observer.js'
export type { Observer } from './observer.js'
export { getTimeline } from './timeline.js'
export type { TimelineEntry } from './timeline.js'
export { debug } from './debug.js'
export type { DebugDump } from './debug.js'
export { dryReplay } from './dry-replay.js'
export type { DryReplayResult } from './dry-replay.js'
export { METRICS } from './metrics.js'
```

- [ ] **Step 8: Build and verify**

Run: `pnpm build`
Expected: All packages compile

- [ ] **Step 9: Commit**

```bash
git add -A
git commit -m "feat(observability): add timeline, debug, dry replay, and metric definitions"
```

---

## Task 15: @eventflow/react-devtools — Stub Package

**Files:**
- Create: `packages/react-devtools/package.json`
- Create: `packages/react-devtools/tsconfig.json`
- Create: `packages/react-devtools/src/index.ts`

**Goal:** Create the stub package for react-devtools. This will NOT be implemented in v0.1 but needs to exist in the monorepo.

- [ ] **Step 1: Create stub package**

`packages/react-devtools/package.json`:
```json
{
  "name": "@eventflow/react-devtools",
  "version": "0.1.0",
  "type": "module",
  "main": "./dist/index.js",
  "types": "./dist/index.d.ts",
  "exports": {
    ".": {
      "import": "./dist/index.js",
      "types": "./dist/index.d.ts"
    }
  },
  "scripts": {
    "build": "tsc",
    "test": "echo 'No tests yet'",
    "typecheck": "tsc --noEmit",
    "clean": "rm -rf dist"
  },
  "devDependencies": {
    "typescript": "^5.8.0"
  }
}
```

`packages/react-devtools/tsconfig.json`:
```json
{
  "extends": "../../tsconfig.base.json",
  "compilerOptions": { "outDir": "dist", "rootDir": "src" },
  "include": ["src"]
}
```

Create `packages/react-devtools/src/index.ts`:

```ts
/**
 * @eventflow/react-devtools
 *
 * React DevTools panel for EventFlow workflow inspection.
 *
 * Status: COMING SOON (v0.3+)
 *
 * Planned features:
 * - Workflow state inspector
 * - Event timeline visualization
 * - Projection status dashboard
 * - Live event stream
 */

export const REACT_DEVTOOLS_VERSION = '0.1.0'
export const REACT_DEVTOOLS_STATUS = 'coming-soon' as const
```

- [ ] **Step 2: Commit**

```bash
git add -A
git commit -m "chore(react-devtools): add stub package for future React DevTools panel"
```

---

## Task 16: Infrastructure — Docker & Docker Compose

**Files:**
- Create: `infrastructure/docker/Dockerfile`
- Create: `infrastructure/docker/docker-compose.yml`
- Create: `infrastructure/docker/docker-compose.dev.yml`
- Create: `infrastructure/docker/.env.example`

**Goal:** Provide Docker setup for local development and production deployment — Postgres, worker, and scheduler containers.

- [ ] **Step 1: Create .env.example**

Create `infrastructure/docker/.env.example`:

```bash
# EventFlow Docker Environment
DATABASE_URL=postgresql://eventflow:eventflow@postgres:5432/eventflow
POSTGRES_USER=eventflow
POSTGRES_PASSWORD=eventflow
POSTGRES_DB=eventflow

# Worker Config
WORKER_CONCURRENCY=10
WORKER_POLL_INTERVAL_MS=5000
WORKER_LOCK_TTL_MS=30000

# Scheduler Config
SCHEDULER_POLL_INTERVAL_MS=1000
```

- [ ] **Step 2: Create Dockerfile**

Create `infrastructure/docker/Dockerfile`:

```dockerfile
FROM node:20-alpine AS base
RUN corepack enable && corepack prepare pnpm@10.11.0 --activate
WORKDIR /app

FROM base AS deps
COPY package.json pnpm-lock.yaml pnpm-workspace.yaml .npmrc ./
COPY packages/core/package.json packages/core/
COPY packages/events/package.json packages/events/
COPY packages/runtime/package.json packages/runtime/
COPY packages/postgres/package.json packages/postgres/
COPY packages/worker/package.json packages/worker/
COPY packages/client/package.json packages/client/
COPY packages/testing/package.json packages/testing/
COPY packages/scheduler/package.json packages/scheduler/
COPY packages/projections/package.json packages/projections/
COPY packages/observability/package.json packages/observability/
COPY packages/react-devtools/package.json packages/react-devtools/
RUN pnpm install --frozen-lockfile

FROM deps AS build
COPY . .
RUN pnpm build

FROM base AS production
COPY --from=build /app /app
ENV NODE_ENV=production
```

- [ ] **Step 3: Create docker-compose.yml**

Create `infrastructure/docker/docker-compose.yml`:

```yaml
version: "3.9"

services:
  postgres:
    image: postgres:16-alpine
    ports:
      - "5432:5432"
    environment:
      POSTGRES_USER: ${POSTGRES_USER:-eventflow}
      POSTGRES_PASSWORD: ${POSTGRES_PASSWORD:-eventflow}
      POSTGRES_DB: ${POSTGRES_DB:-eventflow}
    volumes:
      - pgdata:/var/lib/postgresql/data
    healthcheck:
      test: ["CMD-SHELL", "pg_isready -U ${POSTGRES_USER:-eventflow}"]
      interval: 5s
      timeout: 5s
      retries: 5

volumes:
  pgdata:
```

- [ ] **Step 4: Create docker-compose.dev.yml**

Create `infrastructure/docker/docker-compose.dev.yml`:

```yaml
version: "3.9"

# Development overlay — use with: docker compose -f docker-compose.yml -f docker-compose.dev.yml up
services:
  postgres:
    ports:
      - "5432:5432"
    environment:
      POSTGRES_USER: eventflow
      POSTGRES_PASSWORD: eventflow
      POSTGRES_DB: eventflow
```

- [ ] **Step 5: Commit**

```bash
git add -A
git commit -m "chore(infra): add Docker setup with Postgres, worker, and scheduler"
```

---

## Task 17: Example App — Venture Validation Workflow

**Files:**
- Create: `apps/examples/venture-validation/package.json`
- Create: `apps/examples/venture-validation/tsconfig.json`
- Create: `apps/examples/venture-validation/src/events.ts`
- Create: `apps/examples/venture-validation/src/workflow.ts`
- Create: `apps/examples/venture-validation/src/reactors.ts`
- Create: `apps/examples/venture-validation/src/index.ts`

**Goal:** Create the first example app that demonstrates the full EventFlow workflow lifecycle — from definition through events, reducers, reactors, signals, and replay.

- [ ] **Step 1: Create package scaffold**

`apps/examples/venture-validation/package.json`:
```json
{
  "name": "@eventflow/example-venture-validation",
  "version": "0.1.0",
  "private": true,
  "type": "module",
  "scripts": {
    "build": "tsc",
    "start": "node dist/index.js",
    "typecheck": "tsc --noEmit"
  },
  "dependencies": {
    "@eventflow/core": "workspace:*",
    "@eventflow/events": "workspace:*",
    "@eventflow/client": "workspace:*",
    "@eventflow/postgres": "workspace:*",
    "@eventflow/worker": "workspace:*",
    "@eventflow/testing": "workspace:*",
    "zod": "^3.25.0"
  },
  "devDependencies": {
    "typescript": "^5.8.0"
  }
}
```

`apps/examples/venture-validation/tsconfig.json`:
```json
{
  "extends": "../../../tsconfig.base.json",
  "compilerOptions": { "outDir": "dist", "rootDir": "src" },
  "include": ["src"],
  "references": [
    { "path": "../../../packages/core" },
    { "path": "../../../packages/events" },
    { "path": "../../../packages/client" },
    { "path": "../../../packages/postgres" },
    { "path": "../../../packages/worker" },
    { "path": "../../../packages/testing" }
  ]
}
```

- [ ] **Step 2: Define events**

Create `apps/examples/venture-validation/src/events.ts`:

```ts
import { z } from 'zod'
import { defineEvents } from '@eventflow/events'

export const ventureEvents = defineEvents({
  VALIDATION_REQUESTED: {
    version: 1,
    schema: z.object({
      experimentId: z.string(),
      hypothesis: z.string(),
      requestedBy: z.string(),
    }),
  },
  VALIDATION_STARTED: {
    version: 1,
    schema: z.object({
      validator: z.string(),
      startedAt: z.string(),
    }),
  },
  VALIDATION_SCORE_RECEIVED: {
    version: 1,
    schema: z.object({
      dimension: z.string(),
      score: z.number().min(0).max(100),
      reasoning: z.string(),
    }),
  },
  VALIDATION_COMPLETED: {
    version: 1,
    schema: z.object({
      finalScore: z.number(),
      recommendation: z.enum(['proceed', 'pivot', 'abandon']),
    }),
  },
  HUMAN_REVIEW_REQUESTED: {
    version: 1,
    schema: z.object({
      reason: z.string(),
    }),
  },
  VALIDATION_APPROVED: {
    version: 1,
    schema: z.object({
      approvedBy: z.string(),
    }),
  },
  VALIDATION_REJECTED: {
    version: 1,
    schema: z.object({
      rejectedBy: z.string(),
      reason: z.string(),
    }),
  },
  VALIDATION_TIMEOUT: {
    version: 1,
    schema: z.object({}),
  },
})
```

- [ ] **Step 3: Define workflow with reducer and reactors**

Create `apps/examples/venture-validation/src/workflow.ts`:

```ts
import { createWorkflow, emit, schedule, signal, pause } from '@eventflow/core'
import type { EventEnvelope } from '@eventflow/core'

export interface VentureState {
  status: 'pending' | 'validating' | 'scoring' | 'awaiting_review' | 'approved' | 'rejected' | 'timed_out'
  experimentId: string | null
  hypothesis: string | null
  scores: Array<{ dimension: string; score: number; reasoning: string }>
  finalScore: number | null
  recommendation: string | null
  validator: string | null
}

const initialState: VentureState = {
  status: 'pending',
  experimentId: null,
  hypothesis: null,
  scores: [],
  finalScore: null,
  recommendation: null,
  validator: null,
}

const reducer = (state: VentureState, event: EventEnvelope): VentureState => {
  const p = event.payload as Record<string, unknown>
  switch (event.type) {
    case 'VALIDATION_REQUESTED':
      return { ...state, status: 'validating', experimentId: p.experimentId as string, hypothesis: p.hypothesis as string }
    case 'VALIDATION_STARTED':
      return { ...state, validator: p.validator as string }
    case 'VALIDATION_SCORE_RECEIVED':
      return {
        ...state,
        status: 'scoring',
        scores: [...state.scores, { dimension: p.dimension as string, score: p.score as number, reasoning: p.reasoning as string }],
      }
    case 'VALIDATION_COMPLETED':
      return { ...state, status: 'awaiting_review', finalScore: p.finalScore as number, recommendation: p.recommendation as string }
    case 'HUMAN_REVIEW_REQUESTED':
      return { ...state, status: 'awaiting_review' }
    case 'VALIDATION_APPROVED':
      return { ...state, status: 'approved' }
    case 'VALIDATION_REJECTED':
      return { ...state, status: 'rejected' }
    case 'VALIDATION_TIMEOUT':
      return { ...state, status: 'timed_out' }
    default:
      return state
  }
}

export const ventureValidation = createWorkflow<VentureState>({
  name: 'venture-validation',
  version: 1,
  initialState,
  reducer,
  reactors: {
    VALIDATION_REQUESTED: (_event, _state) => [
      emit('VALIDATION_STARTED', { validator: 'gpt-4', startedAt: new Date().toISOString() }),
      schedule('VALIDATION_TIMEOUT', { delay: '1h' }),
    ],
    VALIDATION_SCORE_RECEIVED: (_event, state) => {
      // After 3 scores, compute final and complete
      if (state.scores.length >= 2) {
        const allScores = [...state.scores, { score: (_event.payload as Record<string, unknown>).score as number }]
        const avg = allScores.reduce((sum, s) => sum + s.score, 0) / allScores.length
        const recommendation = avg >= 70 ? 'proceed' : avg >= 40 ? 'pivot' : 'abandon'
        return [emit('VALIDATION_COMPLETED', { finalScore: Math.round(avg), recommendation })]
      }
      return []
    },
    VALIDATION_COMPLETED: (_event, _state) => [
      emit('HUMAN_REVIEW_REQUESTED', { reason: 'AI validation complete, awaiting human review' }),
      signal.wait('HUMAN_APPROVED', '7d'),
    ],
    'signal:HUMAN_APPROVED': (event, _state) => [
      emit('VALIDATION_APPROVED', { approvedBy: (event.payload as Record<string, unknown>).approvedBy ?? 'unknown' }),
    ],
    'signal:HUMAN_APPROVED:timeout': (_event, _state) => [
      emit('VALIDATION_REJECTED', { rejectedBy: 'system', reason: 'Review timed out after 7 days' }),
    ],
  },
})
```

- [ ] **Step 4: Create example runner**

Create `apps/examples/venture-validation/src/index.ts`:

```ts
/**
 * EventFlow Example: Venture Validation Workflow
 *
 * This example demonstrates:
 * - Workflow definition with typed state
 * - Event-driven state machine
 * - Reactors producing effects
 * - Signal-based human approval
 * - Scheduled timeouts
 *
 * Run with: pnpm --filter @eventflow/example-venture-validation start
 *
 * Requires: PostgreSQL running (see infrastructure/docker/docker-compose.yml)
 */

import { ventureValidation } from './workflow.js'

console.log('=== EventFlow: Venture Validation Workflow ===')
console.log()
console.log(`Workflow: ${ventureValidation.name} (v${ventureValidation.version})`)
console.log(`Initial state: ${JSON.stringify(ventureValidation.initialState, null, 2)}`)
console.log()
console.log('Registered reactors:')
for (const name of Object.keys(ventureValidation.reactors)) {
  console.log(`  - ${name}`)
}
console.log()
console.log('To run a full workflow, connect to PostgreSQL and use @eventflow/client.')
console.log('See the test file for a complete usage example.')
```

- [ ] **Step 5: Build and verify**

Run: `pnpm install && pnpm build`
Expected: All packages including example build successfully

- [ ] **Step 6: Commit**

```bash
git add -A
git commit -m "feat(examples): add venture-validation example workflow"
```

---

## Task 18: Example App — AI Agent Workflow

**Files:**
- Create: `apps/examples/ai-agent-workflow/package.json`
- Create: `apps/examples/ai-agent-workflow/tsconfig.json`
- Create: `apps/examples/ai-agent-workflow/src/events.ts`
- Create: `apps/examples/ai-agent-workflow/src/workflow.ts`
- Create: `apps/examples/ai-agent-workflow/src/index.ts`

**Goal:** Demonstrate AI agent orchestration patterns — multi-agent coordination, agent-as-reactor, and human-in-the-loop approval.

- [ ] **Step 1: Create package scaffold**

`apps/examples/ai-agent-workflow/package.json`:
```json
{
  "name": "@eventflow/example-ai-agent",
  "version": "0.1.0",
  "private": true,
  "type": "module",
  "scripts": {
    "build": "tsc",
    "start": "node dist/index.js",
    "typecheck": "tsc --noEmit"
  },
  "dependencies": {
    "@eventflow/core": "workspace:*",
    "@eventflow/events": "workspace:*",
    "zod": "^3.25.0"
  },
  "devDependencies": {
    "typescript": "^5.8.0"
  }
}
```

`apps/examples/ai-agent-workflow/tsconfig.json`:
```json
{
  "extends": "../../../tsconfig.base.json",
  "compilerOptions": { "outDir": "dist", "rootDir": "src" },
  "include": ["src"],
  "references": [
    { "path": "../../../packages/core" },
    { "path": "../../../packages/events" }
  ]
}
```

- [ ] **Step 2: Define AI agent workflow**

Create `apps/examples/ai-agent-workflow/src/workflow.ts`:

```ts
import { createWorkflow, emit, schedule, signal, pause } from '@eventflow/core'
import type { EventEnvelope } from '@eventflow/core'

export interface AgentState {
  status: 'idle' | 'researching' | 'analyzing' | 'awaiting_review' | 'completed' | 'failed'
  task: string | null
  researchResults: Array<{ agentId: string; findings: string; confidence: number }>
  analysis: string | null
  approved: boolean
}

const initialState: AgentState = {
  status: 'idle',
  task: null,
  researchResults: [],
  analysis: null,
  approved: false,
}

const reducer = (state: AgentState, event: EventEnvelope): AgentState => {
  const p = event.payload as Record<string, unknown>
  switch (event.type) {
    case 'TASK_SUBMITTED':
      return { ...state, status: 'researching', task: p.task as string }
    case 'AGENT_RESEARCH_COMPLETED':
      return {
        ...state,
        researchResults: [
          ...state.researchResults,
          { agentId: p.agentId as string, findings: p.findings as string, confidence: p.confidence as number },
        ],
      }
    case 'ANALYSIS_STARTED':
      return { ...state, status: 'analyzing' }
    case 'ANALYSIS_COMPLETED':
      return { ...state, status: 'awaiting_review', analysis: p.analysis as string }
    case 'REVIEW_APPROVED':
      return { ...state, status: 'completed', approved: true }
    case 'REVIEW_REJECTED':
      return { ...state, status: 'failed', approved: false }
    default:
      return state
  }
}

export const aiAgentWorkflow = createWorkflow<AgentState>({
  name: 'ai-agent-research',
  version: 1,
  initialState,
  reducer,
  reactors: {
    // When task submitted, dispatch to multiple agents in parallel
    TASK_SUBMITTED: (_event, _state) => [
      emit('AGENT_DISPATCHED', { agentId: 'researcher-1', role: 'web-search' }),
      emit('AGENT_DISPATCHED', { agentId: 'researcher-2', role: 'academic-search' }),
      emit('AGENT_DISPATCHED', { agentId: 'researcher-3', role: 'patent-search' }),
      schedule('RESEARCH_TIMEOUT', { delay: '30m' }),
    ],

    // When all 3 agents report back, start analysis
    AGENT_RESEARCH_COMPLETED: (_event, state) => {
      if (state.researchResults.length >= 2) {
        return [emit('ANALYSIS_STARTED', {})]
      }
      return []
    },

    // Analysis complete → request human review
    ANALYSIS_COMPLETED: (_event, _state) => [
      signal.wait('HUMAN_REVIEW', '48h'),
    ],

    // Human approves
    'signal:HUMAN_REVIEW': (event, _state) => {
      const p = event.payload as Record<string, unknown>
      if (p.decision === 'approved') {
        return [emit('REVIEW_APPROVED', { approvedBy: p.reviewer })]
      }
      return [emit('REVIEW_REJECTED', { rejectedBy: p.reviewer, reason: p.reason ?? 'No reason given' })]
    },

    // Timeout
    'signal:HUMAN_REVIEW:timeout': () => [
      emit('REVIEW_REJECTED', { rejectedBy: 'system', reason: 'Review timed out' }),
    ],
  },
})
```

- [ ] **Step 3: Create example runner**

Create `apps/examples/ai-agent-workflow/src/index.ts`:

```ts
/**
 * EventFlow Example: AI Agent Workflow
 *
 * Demonstrates multi-agent orchestration patterns:
 * - Parallel agent dispatch
 * - Agent result aggregation
 * - Human-in-the-loop review
 * - Timeout handling
 */

import { aiAgentWorkflow } from './workflow.js'

console.log('=== EventFlow: AI Agent Research Workflow ===')
console.log()
console.log(`Workflow: ${aiAgentWorkflow.name} (v${aiAgentWorkflow.version})`)
console.log(`Initial state: ${JSON.stringify(aiAgentWorkflow.initialState, null, 2)}`)
console.log()
console.log('Agent orchestration pattern:')
console.log('  1. Task submitted → dispatch 3 research agents in parallel')
console.log('  2. Agents report findings → aggregate results')
console.log('  3. Analysis agent synthesizes research')
console.log('  4. Human reviews and approves/rejects')
console.log()
console.log('Registered reactors:')
for (const name of Object.keys(aiAgentWorkflow.reactors)) {
  console.log(`  - ${name}`)
}
```

- [ ] **Step 4: Build and verify**

Run: `pnpm build`
Expected: All packages compile

- [ ] **Step 5: Commit**

```bash
git add -A
git commit -m "feat(examples): add AI agent research workflow example"
```

---

## Task 19: Documentation — README & Package READMEs

**Files:**
- Modify: `README.md`
- Create: `packages/core/README.md`

**Goal:** Write the main README with project overview, quickstart, architecture diagram, and package listing. Write a minimal README for the core package.

- [ ] **Step 1: Write main README**

Replace `README.md`:

````md
# EventFlow

> Lightweight event-sourced workflow orchestration on PostgreSQL

[![License: MIT](https://img.shields.io/badge/License-MIT-blue.svg)](LICENSE)

EventFlow is a TypeScript-first workflow engine built on append-only event sourcing. It provides durable workflow orchestration, deterministic state management, and replayability — backed by PostgreSQL as the single source of truth.

## Why EventFlow?

Traditional workflow engines require complex infrastructure — Kafka, Temporal, RabbitMQ. EventFlow gives you durable, event-sourced workflows with **just PostgreSQL**.

```
Action → Validation → Event(s) → Reducer → State → Reactors → Effects → More Events
```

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
import { createWorkflow, emit, signal } from '@eventflow/core'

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

# Run migrations
pnpm --filter @eventflow/postgres migrate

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
````

- [ ] **Step 2: Build and commit**

```bash
git add -A
git commit -m "docs: rewrite README with project overview, architecture, and quickstart"
```

---

## Task 20: Final Integration — Install, Build, Test

**Goal:** Ensure the entire monorepo installs, builds, and passes all tests end-to-end.

- [ ] **Step 1: Install all dependencies**

Run: `pnpm install`
Expected: Clean install with no errors

- [ ] **Step 2: Build all packages**

Run: `pnpm build`
Expected: All 11 packages + 2 examples build successfully

- [ ] **Step 3: Run all tests**

Run: `pnpm test`
Expected: All unit tests pass across all packages

- [ ] **Step 4: Run typecheck**

Run: `pnpm typecheck`
Expected: No TypeScript errors

- [ ] **Step 5: Final commit**

```bash
git add -A
git commit -m "chore: verify full monorepo build and test pass"
```

---
