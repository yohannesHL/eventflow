# Changelog

## v0.1.0 (2026-05-16)

Initial release — complete framework scaffold.

### Packages

- **@eventflow/core** — Types, effect builders, workflow/action factories
- **@eventflow/events** — Schema registry, validation, upcasters
- **@eventflow/runtime** — Replay engine, executor, determinism checker
- **@eventflow/postgres** — Event store, migrations, queries
- **@eventflow/worker** — Daemon with polling, LISTEN/NOTIFY, locking
- **@eventflow/client** — Developer API
- **@eventflow/testing** — Test harness, in-memory store
- **@eventflow/scheduler** — Timer/cron management
- **@eventflow/projections** — CQRS read models
- **@eventflow/observability** — Debug tools, metrics
- **@eventflow/react-devtools** — Stub (coming v0.3)

### Features

- Event sourcing with append-only log
- Deterministic state management via pure reducers
- Declarative effects (emit, schedule, retry, etc.)
- Test harness with given/when/then pattern
- PostgreSQL as single source of truth
- Worker daemon with LISTEN/NOTIFY
- Scheduler daemon for delayed/cron events
- CQRS projections with checkpoints
- Multi-tenant isolation
- Timeline & debug tools

### Examples

- AI agent orchestration
- Experiment validation workflow

### Documentation

- Complete guide (introduction, quick start, concepts, etc.)
- API reference for all packages
- Production deployment guide
