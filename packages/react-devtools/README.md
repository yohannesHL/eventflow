# @eventflow/react-devtools

> React DevTools panel for EventFlow workflow inspection (Coming Soon)

## Status: 🚧 Coming Soon (v0.3+)

This package is planned for a future release and is not yet available.

## Planned Features

### Workflow Inspector

- Real-time workflow state viewer
- Event history with time-travel debugging
- Reactor execution trace
- Effect visualization

### Event Timeline

- Visual timeline of all events
- State snapshots at each event
- Effect sidebar showing what was triggered
- Search and filter by event type

### Projection Dashboard

- Live projection status
- Checkpoint positions
- Rebuild progress tracking
- Query projection state

### Live Event Stream

- Real-time event feed across all workflows
- Filter by tenant, workflow, or event type
- Pause/resume stream
- Export events to JSON

## Placeholder Usage

While the devtools are under development, you can use the observability package for debugging:

```typescript
import { createObserver, getTimeline, debug } from '@eventflow/observability'

const observer = createObserver(store, workflow)

// Get timeline
const timeline = await observer.getTimeline('workflow-123')

// Get debug dump
const dump = await observer.debug('workflow-123')

console.log(dump)
```

## Installation

Not yet available. This package will be published when ready.

```bash
# Future installation:
pnpm add -D @eventflow/react-devtools
```

## Roadmap

- **v0.3**: Initial release with basic workflow inspector
- **v0.4**: Event timeline and time-travel debugging
- **v0.5**: Projection dashboard
- **v0.6**: Live event stream and advanced filters

## Contributing

Interested in helping build the React DevTools? Check out the [contributing guide](../../CONTRIBUTING.md) or open an issue on GitHub.

---

**Part of [EventFlow](../../README.md)** — Event-sourced workflow orchestration on PostgreSQL
