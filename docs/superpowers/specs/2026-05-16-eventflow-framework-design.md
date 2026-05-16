# EventFlow — Framework Design Specification

**Date:** 2026-05-16
**Status:** Draft
**Author:** Yohannes Libanos + Copilot

---

## 1. Overview

EventFlow is a lightweight event-sourced workflow orchestration engine built on PostgreSQL. It provides durable workflow orchestration, append-only event sourcing, saga-like state management, deterministic workflow execution, replayability, asynchronous task coordination, and lightweight distributed processing — without requiring Kafka, Temporal, RabbitMQ, or complex infrastructure.

### Core Philosophy

Everything is: **Action → Validation → Event(s) → Reducer → State → Reactors(event, state) → Effects → New Actions/Events**

The database (PostgreSQL) is the single source of truth. State is NEVER stored directly — it is always derived by replaying events through a deterministic reducer. Each workflow instance is an event-sourced actor.

### Design Goals

1. **Simple mental model** — Redux-like, developers understand it quickly
2. **Durable execution** — workflows survive crashes and restarts
3. **Full replayability** — entire workflows can be replayed from events
4. **Event sourcing** — all workflow changes are append-only events
5. **Deterministic state** — state derives entirely from events
6. **AI-agent friendly** — easy for autonomous agents to consume/emit events
7. **Open-source quality** — polished, extensible, well-documented
8. **Low operational overhead** — single Postgres instance works initially
9. **Multi-tenant from day one** — tenant_id on all core tables

### Tech Stack

- TypeScript / Node.js
- PostgreSQL (sole infrastructure dependency)
- pnpm monorepo + Turborepo
- Kysely (type-safe SQL builder)
- Zod (schema validation)
- Vitest (testing)

---

## 2. Core Abstractions

### Action (like Redux)

An intent to do something. Validated before producing events.

```ts
const startValidation = defineAction({
  name: 'StartValidation',
  schema: z.object({ experimentId: z.string() }),
  validate: (payload, state) => { /* business rules */ },
  toEvents: (payload) => [{ type: 'VALIDATION_REQUESTED', payload }],
})
```

### Event

An immutable fact that happened. Append-only. Sequenced per workflow.

```ts
{
  id: UUID,
  workflowId: UUID,
  tenantId: UUID,
  type: string,
  version: number,        // event schema version
  sequence: number,       // per-workflow, gapless, monotonic
  globalSequence: number, // global ordering (gaps ok)
  payload: Record<string, unknown>,
  metadata: Record<string, unknown>,
  causationId: UUID | null,   // event that caused this event
  correlationId: UUID | null, // ties all events in a logical flow
  createdAt: Date,
}
```

**Why causation_id:** Traces which event caused this one. Essential for debugging event chains.

**Why correlation_id:** Groups all events across a logical business operation, even spanning multiple workflows.

### Reducer

A pure function: `(state, event) => newState`. Deterministic. No side effects.

**Strict determinism rules for reducers:**
- NO randomness (`Math.random()`)
- NO time access (`Date.now()`, `new Date()`)
- NO UUID generation
- NO external I/O (network, filesystem, database)
- NO mutable global state
- Pure computation only

```ts
const reducer = (state: VentureState, event: VentureEvent): VentureState => {
  switch (event.type) {
    case 'VALIDATION_REQUESTED':
      return { ...state, status: 'validating' }
    case 'VALIDATION_COMPLETED':
      return { ...state, status: 'validated', scores: [...state.scores, event.payload.score] }
    default:
      return state
  }
}
```

### Reactor

Reacts to `(event, state)` and returns typed effect descriptors. Formerly called "handlers."

**Reactors may NOT:**
- Directly mutate workflow state
- Perform side effects inline (must return effect descriptors)
- Access wall-clock time (use `schedule` effects for delays)

```ts
const reactors = {
  VALIDATION_REQUESTED: (event, state, ctx) => [
    emit('VALIDATION_STARTED', { validator: 'gpt-4' }),
    schedule('VALIDATION_TIMEOUT', { delay: '1h' }),
  ],
}
```

### Effect System

All side effects are typed descriptors — data, not execution:

```ts
type Effect =
  | { type: 'emit'; eventType: string; payload: unknown }
  | { type: 'schedule'; eventType: string; delay: string; payload?: unknown }
  | { type: 'retry'; maxAttempts: number; backoff: BackoffStrategy }
  | { type: 'action'; name: string; payload: unknown }
  | { type: 'signal.wait'; signalName: string; timeout?: string }
  | { type: 'pause'; reason: string }
  | { type: 'log'; level: LogLevel; message: string }
  | { type: 'noop' }
```

The runtime executes these effects. During replay, effects are skipped (recorded events are replayed instead).

Builder functions:
```ts
const emit     = <T>(type: string, payload: T): EmitEffect => (...)
const schedule = (eventType: string, opts: ScheduleOpts): ScheduleEffect => (...)
const retry    = (opts: RetryOpts): RetryEffect => (...)
const signal   = { wait: (name: string, timeout?: string): SignalWaitEffect => (...) }
const pause    = (reason: string): PauseEffect => (...)
```

### Workflow Signals

External async inputs for approvals, webhooks, and agent coordination:

```ts
// Client sends a signal
await client.signal(workflowId, 'HUMAN_APPROVED', { approvedBy: 'user-42' })

// Reactor waits for a signal
reactors: {
  APPROVAL_NEEDED: (event, state) => [
    signal.wait('HUMAN_APPROVED', { timeout: '7d' }),
  ],
  'signal:HUMAN_APPROVED': (event, state) => [
    emit('APPROVAL_COMPLETED', event.payload),
  ],
  'signal:HUMAN_APPROVED:timeout': (event, state) => [
    emit('APPROVAL_TIMED_OUT', {}),
  ],
}
```

Signals produce a `SIGNAL_RECEIVED` event in the event log. Deterministic on replay.

### Workflow Definition

```ts
const ventureValidation = createWorkflow({
  name: 'venture-validation',
  version: 1,
  initialState: { status: 'pending', scores: [] },
  schema: { state: VentureStateSchema, events: VentureEventMap },
  reducer,
  reactors: { ... },
})
```

### Workflow Lifecycle States

`created → running → paused → completed | failed | cancelled`

---

## 3. Package Architecture

### Monorepo Structure

```
eventflow/
├── apps/
│   ├── docs/                    # Documentation site (Astro/Starlight)
│   ├── examples/                # Example apps
│   │   ├── ai-agent-workflow/
│   │   ├── venture-validation/
│   │   ├── onboarding-pipeline/
│   │   └── approval-workflow/
│   └── playground/              # Interactive workflow sandbox
├── packages/
│   ├── core/                    # Workflow defs, reducers, effect types, signals, actions
│   ├── runtime/                 # Execution engine: effect executor, replay, determinism
│   ├── postgres/                # Event store, migrations, Kysely queries
│   ├── worker/                  # Daemon: polling, LISTEN/NOTIFY, lock management
│   ├── client/                  # Developer API: dispatch, query, pause/resume/signal
│   ├── events/                  # Event schemas, versioning, upcasters
│   ├── projections/             # CQRS projection system with checkpoints
│   ├── scheduler/               # Timer/cron management
│   ├── observability/           # Tracing, execution history, OpenTelemetry
│   ├── testing/                 # Replay, simulation, test harness
│   └── react-devtools/          # Optional React dev panel (stub initially)
├── infrastructure/
│   ├── docker/
│   │   ├── Dockerfile
│   │   └── docker-compose.yml
│   └── migrations/              # SQL migration files
├── turbo.json
├── pnpm-workspace.yaml
├── package.json
├── tsconfig.base.json
└── vitest.workspace.ts
```

### Package Responsibilities

**`@eventflow/core`** — Zero dependencies on Postgres. Defines:
- `createWorkflow()` — workflow definition factory
- `defineAction()` — action definition with validation
- `defineEvents()` — event type map with versioning
- Effect builder functions (`emit`, `schedule`, `signal`, `pause`, `retry`)
- TypeScript types for State, Event, Reducer, Reactor, Effect
- Determinism validation utilities

**`@eventflow/runtime`** — Execution engine, separate from worker infra:
- Event replay: snapshot + events after snapshot → reduce → state
- Reactor execution: event + state → effect descriptors
- Effect interpretation: execute effects or skip during replay
- Determinism enforcement (optional runtime checks)
- Snapshot management (create every N events)
- Idempotency checking via `handler_executions`

**`@eventflow/postgres`** — Event store implementation:
- `createPostgresStore()` — store factory
- `appendEvents()` — transactional event append with optimistic concurrency
- `loadEvents()` — load events for a workflow (optionally after sequence N)
- `loadSnapshot()` / `saveSnapshot()` — snapshot management
- `acquireLock()` / `releaseLock()` / `heartbeat()` — workflow locking
- Database migrations (Kysely migrator)
- LISTEN/NOTIFY helpers

**`@eventflow/worker`** — Daemon infrastructure:
- `createWorker()` — worker factory
- LISTEN/NOTIFY subscription + polling fallback
- Concurrent workflow processing (configurable concurrency)
- Lock acquisition and heartbeat
- Retry scheduling with configurable backoff
- Dead letter handling
- Graceful shutdown

**`@eventflow/client`** — Developer-facing API:
- `dispatch(actionName, payload)` — dispatch an action
- `getState(workflowId)` — derive current state
- `getEvents(workflowId)` — load event history
- `signal(workflowId, signalName, payload)` — send signal
- `pause(workflowId)` / `resume(workflowId)`
- `cancel(workflowId)`
- `replay(workflowId)` — replay and return state history
- `subscribe(eventTypes, handler)` — event subscription
- `retryDeadLetter(deadLetterId)` — retry failed effects

**`@eventflow/events`** — Event schema management:
- `defineEvents()` — event type map with Zod schemas
- Event versioning with upcasters
- `upcaster(v1Event) => v2Event` transformations
- Schema validation on event creation and replay

**`@eventflow/projections`** — CQRS read models:
- `createProjection()` — projection definition
- `createProjectionRunner()` — continuous projection processor
- Checkpoint-based resumable replay
- Projection rebuild from scratch
- Custom storage backends (JSONB or custom tables)

**`@eventflow/scheduler`** — Timer and cron management:
- `createScheduler()` — scheduler daemon
- Polls `scheduled_events` table for pending timers
- Fires timers as workflow events
- Cron expression support for recurring schedules
- Deterministic timer semantics (no re-fire on replay)

**`@eventflow/observability`** — Debugging and tracing:
- `createObserver()` — observer factory
- OpenTelemetry auto-instrumentation
- `getTimeline(workflowId)` — full execution timeline
- `debug(workflowId)` — events + states + failures
- `dryReplay(workflowId)` — replay without side effects
- Metrics: event counts, reactor durations, projection lag, worker health

**`@eventflow/testing`** — Test utilities:
- `createTestHarness(workflow)` — given/when/then test harness
- `verifyReplay(events)` — replay verification
- `assertDeterministic(events)` — replay twice, compare states
- `getEffects(eventType, state)` — inspect reactor effects
- In-memory event store for unit tests
- Time travel utilities

**`@eventflow/react-devtools`** — (Stub for v1, implement later)
- Workflow state inspector
- Event timeline visualization
- Projection status dashboard

---

## 4. Database Schema

### Table: workflows

```sql
CREATE TABLE workflows (
  id              UUID PRIMARY KEY DEFAULT gen_random_uuid(),
  tenant_id       UUID NOT NULL,
  name            TEXT NOT NULL,
  version         INTEGER NOT NULL DEFAULT 1,
  status          TEXT NOT NULL DEFAULT 'created',
  current_seq     BIGINT NOT NULL DEFAULT 0,
  metadata        JSONB DEFAULT '{}',
  correlation_id  UUID,
  created_at      TIMESTAMPTZ NOT NULL DEFAULT now(),
  updated_at      TIMESTAMPTZ NOT NULL DEFAULT now()
);
CREATE INDEX idx_workflows_tenant_status ON workflows(tenant_id, status);
CREATE INDEX idx_workflows_correlation ON workflows(correlation_id) WHERE correlation_id IS NOT NULL;
CREATE INDEX idx_workflows_name ON workflows(tenant_id, name);
```

### Table: workflow_events

```sql
CREATE TABLE workflow_events (
  id              UUID PRIMARY KEY DEFAULT gen_random_uuid(),
  workflow_id     UUID NOT NULL REFERENCES workflows(id),
  tenant_id       UUID NOT NULL,
  type            TEXT NOT NULL,
  version         INTEGER NOT NULL DEFAULT 1,
  sequence        BIGINT NOT NULL,
  global_sequence BIGSERIAL,
  payload         JSONB NOT NULL DEFAULT '{}',
  metadata        JSONB DEFAULT '{}',
  causation_id    UUID,
  correlation_id  UUID,
  created_at      TIMESTAMPTZ NOT NULL DEFAULT now(),
  UNIQUE(workflow_id, sequence)
);
CREATE INDEX idx_events_workflow_seq ON workflow_events(workflow_id, sequence);
CREATE INDEX idx_events_global ON workflow_events(global_sequence);
CREATE INDEX idx_events_type ON workflow_events(tenant_id, type);
CREATE INDEX idx_events_correlation ON workflow_events(correlation_id) WHERE correlation_id IS NOT NULL;
```

### Table: workflow_snapshots

```sql
CREATE TABLE workflow_snapshots (
  id              UUID PRIMARY KEY DEFAULT gen_random_uuid(),
  workflow_id     UUID NOT NULL REFERENCES workflows(id),
  tenant_id       UUID NOT NULL,
  sequence        BIGINT NOT NULL,
  state           JSONB NOT NULL,
  version         INTEGER NOT NULL DEFAULT 1,
  created_at      TIMESTAMPTZ NOT NULL DEFAULT now(),
  UNIQUE(workflow_id, sequence)
);
```

### Table: handler_executions

```sql
CREATE TABLE handler_executions (
  id              UUID PRIMARY KEY DEFAULT gen_random_uuid(),
  workflow_id     UUID NOT NULL REFERENCES workflows(id),
  tenant_id       UUID NOT NULL,
  event_id        UUID NOT NULL REFERENCES workflow_events(id),
  handler_name    TEXT NOT NULL,
  idempotency_key TEXT NOT NULL,
  status          TEXT NOT NULL DEFAULT 'completed',
  result          JSONB,
  error           JSONB,
  attempts        INTEGER NOT NULL DEFAULT 1,
  executed_at     TIMESTAMPTZ NOT NULL DEFAULT now(),
  UNIQUE(idempotency_key)
);
CREATE INDEX idx_handler_exec_workflow ON handler_executions(workflow_id, event_id);
```

### Table: workflow_locks

```sql
CREATE TABLE workflow_locks (
  workflow_id     UUID PRIMARY KEY REFERENCES workflows(id),
  worker_id       TEXT NOT NULL,
  locked_at       TIMESTAMPTZ NOT NULL DEFAULT now(),
  expires_at      TIMESTAMPTZ NOT NULL,
  heartbeat_at    TIMESTAMPTZ NOT NULL DEFAULT now()
);
CREATE INDEX idx_locks_expires ON workflow_locks(expires_at);
```

### Table: scheduled_events

```sql
CREATE TABLE scheduled_events (
  id              UUID PRIMARY KEY DEFAULT gen_random_uuid(),
  workflow_id     UUID NOT NULL REFERENCES workflows(id),
  tenant_id       UUID NOT NULL,
  event_type      TEXT NOT NULL,
  payload         JSONB NOT NULL DEFAULT '{}',
  scheduled_for   TIMESTAMPTZ NOT NULL,
  status          TEXT NOT NULL DEFAULT 'pending',
  cron_expr       TEXT,
  created_at      TIMESTAMPTZ NOT NULL DEFAULT now(),
  fired_at        TIMESTAMPTZ
);
CREATE INDEX idx_scheduled_pending ON scheduled_events(status, scheduled_for) WHERE status = 'pending';
CREATE INDEX idx_scheduled_workflow ON scheduled_events(workflow_id);
```

### Table: workflow_projections

```sql
CREATE TABLE workflow_projections (
  id              UUID PRIMARY KEY DEFAULT gen_random_uuid(),
  tenant_id       UUID NOT NULL,
  projection_name TEXT NOT NULL,
  last_global_seq BIGINT NOT NULL DEFAULT 0,
  state           JSONB NOT NULL DEFAULT '{}',
  version         INTEGER NOT NULL DEFAULT 1,
  updated_at      TIMESTAMPTZ NOT NULL DEFAULT now(),
  UNIQUE(tenant_id, projection_name)
);
```

### Table: dead_letter_events

```sql
CREATE TABLE dead_letter_events (
  id              UUID PRIMARY KEY DEFAULT gen_random_uuid(),
  workflow_id     UUID NOT NULL,
  tenant_id       UUID NOT NULL,
  event_id        UUID,
  handler_name    TEXT NOT NULL,
  error           JSONB NOT NULL,
  attempts        INTEGER NOT NULL,
  max_attempts    INTEGER NOT NULL,
  payload         JSONB NOT NULL,
  created_at      TIMESTAMPTZ NOT NULL DEFAULT now()
);
CREATE INDEX idx_dead_letter_tenant ON dead_letter_events(tenant_id);
```

### Table: workflow_execution_history

```sql
CREATE TABLE workflow_execution_history (
  id              UUID PRIMARY KEY DEFAULT gen_random_uuid(),
  workflow_id     UUID NOT NULL REFERENCES workflows(id),
  tenant_id       UUID NOT NULL,
  event_id        UUID REFERENCES workflow_events(id),
  reactor_name    TEXT,
  effects         JSONB NOT NULL DEFAULT '[]',
  status          TEXT NOT NULL,
  error           JSONB,
  worker_id       TEXT NOT NULL,
  duration_ms     INTEGER,
  attempt         INTEGER NOT NULL DEFAULT 1,
  started_at      TIMESTAMPTZ NOT NULL DEFAULT now(),
  completed_at    TIMESTAMPTZ
);
CREATE INDEX idx_exec_history_workflow ON workflow_execution_history(workflow_id);
CREATE INDEX idx_exec_history_status ON workflow_execution_history(status) WHERE status != 'completed';
```

### Concurrency Strategy

- **Optimistic concurrency:** `UNIQUE(workflow_id, sequence)` prevents duplicate events
- **Event append:** `current_seq + 1` in transaction, atomic update of `workflows.current_seq`
- **Worker locking:** `SELECT ... FOR UPDATE SKIP LOCKED` for short operations, `workflow_locks` table for long-running
- **Advisory locks:** `pg_advisory_xact_lock(workflow_id)` for workflow-level exclusivity

---

## 5. Worker Architecture

### Execution Flow

```
Worker Daemon
├── 1. LISTEN on 'eventflow_workflow_ready'
├── 2. Fallback poll every {pollInterval}ms
│
└── Workflow Processing Loop:
    ├── a. SELECT workflow FOR UPDATE SKIP LOCKED
    │      WHERE status IN ('running')
    │      AND has unprocessed events (events without handler_executions records)
    ├── b. Acquire advisory lock
    ├── c. Load snapshot (if exists) + events after snapshot
    ├── d. Replay: reduce events → state
    ├── e. Find unprocessed events (check handler_executions)
    ├── f. Execute reactors: reactor(event, state, ctx) → Effect[]
    ├── g. Runtime executes effects:
    │      ├── emit → append event (transactional)
    │      ├── schedule → insert into scheduled_events
    │      ├── signal.wait → mark workflow as waiting
    │      ├── action → validate + produce events
    │      └── retry → schedule retry attempt
    ├── h. Log execution to workflow_execution_history
    └── i. Release lock, heartbeat
```

### Concurrency Model

- **Single-writer per workflow instance** — one worker processes one workflow at a time
- **Multiple workers** can process different workflows concurrently
- **Concurrency slots** — each worker has configurable concurrent slots (default: 10)
- **Worker ID** — unique per worker instance, generated at startup

### LISTEN/NOTIFY + Polling

```
Event appended → pg_notify('eventflow_workflow_ready', workflow_id)
                          ↓
Worker receives notification → immediately processes that workflow
                          +
Fallback poll every N ms → catches missed notifications (e.g., worker restart)
```

### Retry Strategy

```ts
type RetryConfig = {
  maxAttempts: number         // default: 3
  backoff: 'fixed' | 'linear' | 'exponential'
  baseDelay: number           // ms, default: 1000
  maxDelay: number            // ms, default: 60000
  jitter: boolean             // default: true
}
```

Per-reactor retry override supported.

### Failure Semantics

| Phase | Behavior |
|-------|----------|
| Action validation | Rejected, no event, error to caller |
| Event append | Transaction rollback, caller retries |
| Reducer | FATAL — code bug, workflow marked failed, requires fix + replay |
| Reactor execution | Retry with backoff, dead letter after max attempts |
| Effect execution | Individual retry, partial completion tracked, idempotency prevents re-execution |
| Worker crash | Lock TTL expires, another worker picks up, replays from last committed event |

**Commit boundary:** Events commit BEFORE reactors execute. Reactor failure never loses events.

### Scaling

| Scale | Approach |
|-------|----------|
| Small (< 1K/day) | Single worker, single Postgres |
| Medium (1K-100K/day) | 2-5 workers, PgBouncer connection pooler |
| Large (100K-1M/day) | 10+ workers, read replicas for projections, partitioned events |
| Very Large (1M+/day) | Partitioned workflow_events, dedicated projection DBs |

---

## 6. Projection System

### Design

Projections consume the global event stream and build read models (CQRS).

```ts
const projection = createProjection({
  name: 'venture-dashboard',
  version: 1,
  init: () => ({ totalExperiments: 0, avgScore: 0 }),
  projectors: {
    VALIDATION_COMPLETED: (state, event) => ({
      ...state, totalExperiments: state.totalExperiments + 1,
    }),
  },
})
```

### Checkpoints

Each projection tracks `last_global_seq`. On restart, resumes from checkpoint. Rebuild: reset to 0, replay all.

### Eventual Consistency

Projections are always eventually consistent. Lag bounded by `batchSize * pollInterval`. Near-real-time via LISTEN/NOTIFY.

---

## 7. Observability

### Metrics (OpenTelemetry)

- `eventflow.events.appended` — counter by type
- `eventflow.reactors.executed` — counter by name + status
- `eventflow.reactors.duration_ms` — histogram
- `eventflow.workers.active` — gauge
- `eventflow.projections.lag` — gauge by name
- `eventflow.dead_letters.count` — counter
- `eventflow.workflows.active` — gauge by status

### Debugging Tools

- `getTimeline(workflowId)` — events + reactor executions + effects + signals
- `debug(workflowId)` — full diagnostic with state at each step
- `dryReplay(workflowId)` — replay without side effects, flag divergences

---

## 8. AI Agent Patterns

### Pattern 1: Agent as Reactor

Agents are reactors — they receive events and return effects.

### Pattern 2: Agent as External Producer

Agents subscribe to events via the client, produce results via `dispatch()`.

### Pattern 3: Multi-Agent Coordination

Multiple agents produce partial results. Workflow waits for all, then requests human review via signals.

### Pattern 4: Human-in-the-Loop

Workflows pause with `signal.wait('HUMAN_APPROVED')`. External systems (UI, Slack bot) send signals via the client API.

---

## 9. Event Schema Evolution

- Events carry a `version` field
- Upcasters transform old shapes to current: `upcaster(v1Event) => v2Event`
- Upcasters run transparently during replay
- Breaking changes = new event type (never mutate existing semantics)

---

## 10. Timer Semantics

Timers are modeled as events:
```
TIMER_SCHEDULED → stored in scheduled_events
                → scheduler fires at scheduled_for
TIMER_FIRED → appended as workflow event
```

On replay: `TIMER_FIRED` events are replayed from the log. Scheduler does NOT re-fire.

---

## 11. What NOT to Build Initially

- `react-devtools` — stub only
- `awaitEvent`/`awaitSignal` sugar — v2 feature
- Kafka integration — only if Postgres becomes bottleneck
- WebSocket subscriptions — after core projections work
- Plugin registry — design extension points, don't build registry
- GraphQL API — REST-first
- Multi-database support — Postgres only

---

## 12. Open-Source Roadmap

### v0.1 — Foundation
- Core types, effect system, workflow definitions
- PostgreSQL event store with migrations
- Runtime with replay and determinism
- Worker with LISTEN/NOTIFY + polling
- Client API
- Testing package
- Basic example (venture-validation)

### v0.2 — Orchestration
- Scheduler (timers + cron)
- Signals and human-in-the-loop
- Projections with checkpoints
- Dead letter handling
- More examples

### v0.3 — Observability
- OpenTelemetry integration
- Execution timeline
- Debug utilities
- Documentation site

### v1.0 — Production Ready
- Battle-tested with real workloads
- Comprehensive documentation
- CLI tools
- Migration utilities
- Performance benchmarks

---

## 13. Comparison vs Alternatives

| Feature | EventFlow | Temporal | Kafka + Custom | BullMQ |
|---------|-----------|----------|----------------|--------|
| Infrastructure | Postgres only | Temporal server + Cassandra/MySQL | Kafka + Zookeeper + DB | Redis |
| Mental model | Redux-like events | Async functions | Pub/sub streams | Job queues |
| Event sourcing | Native | Implicit journal | Manual | None |
| Replay | Full from events | Via event history | Manual from topic | None |
| Multi-tenant | Built-in | Namespace-based | Topic-based | Queue-based |
| Complexity | Low | High | Very High | Low |
| Scalability | Medium-High | Very High | Very High | Medium |
| Best for | Event-driven workflows, AI agents | Complex orchestration | High-throughput streaming | Background jobs |
