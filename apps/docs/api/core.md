# @eventflow/core

Core types, workflow factory, and effect builders.

## Types

### Workflow Types

```ts
interface WorkflowDefinition<State = unknown> {
  name: string
  version: number
  initialState: State
  reducer: ReducerFn<State>
  reactors: ReactorMap<State>
  snapshotConfig?: SnapshotConfig
}

type ReducerFn<State> = (state: State, event: EventEnvelope) => State

type ReactorFn<State> = (
  event: EventEnvelope,
  state: State
) => Effect[] | Promise<Effect[]>

type ReactorMap<State> = Record<string, ReactorFn<State>>
```

### Event Types

```ts
interface EventEnvelope {
  id: string
  workflowId: string
  tenantId: string
  type: string
  payload: unknown
  version: number
  sequenceNumber: number
  timestamp: Date
  causedBy: string | null
  metadata: EventMetadata
}

interface EventMetadata {
  correlationId?: string
  causationId?: string
  userId?: string
  isReplay?: boolean
  tags?: Record<string, string>
}

interface WorkflowEvent {
  type: string
  payload: unknown
}

interface NewEvent {
  type: string
  payload: unknown
  metadata?: EventMetadata
}
```

### Effect Types

```ts
type Effect =
  | EmitEffect
  | ScheduleEffect
  | RetryEffect
  | ActionEffect
  | SignalWaitEffect
  | PauseEffect
  | LogEffect
  | NoopEffect

interface EmitEffect {
  type: 'emit'
  eventType: string
  payload: unknown
  metadata?: EventMetadata
}

interface ScheduleEffect {
  type: 'schedule'
  eventType: string
  delay?: string
  cron?: string
  payload?: unknown
  metadata?: EventMetadata
}

interface RetryEffect {
  type: 'retry'
  maxAttempts?: number
  backoff?: BackoffStrategy
  baseDelay?: number
}

type BackoffStrategy = 'fixed' | 'exponential' | 'linear'

interface ActionEffect {
  type: 'action'
  workflowName: string
  action: WorkflowEvent
  workflowId?: string
}

interface SignalWaitEffect {
  type: 'signal.wait'
  signalType: string
  timeout?: string
}

interface PauseEffect {
  type: 'pause'
}

interface LogEffect {
  type: 'log'
  level: LogLevel
  message: string
}

type LogLevel = 'debug' | 'info' | 'warn' | 'error'

interface NoopEffect {
  type: 'noop'
}
```

### Workflow Instance Types

```ts
interface WorkflowInstance {
  workflowId: string
  workflowName: string
  tenantId: string
  status: WorkflowStatus
  state: unknown
  version: number
  sequenceNumber: number
  createdAt: Date
  updatedAt: Date
  paused: boolean
  lockedUntil: Date | null
  lockedBy: string | null
}

type WorkflowStatus = 'ready' | 'completed' | 'failed' | 'paused'
```

### Action Types

```ts
interface ActionDefinition {
  name: string
  schema: ZodSchema
  toEvent: (payload: unknown) => WorkflowEvent
}

interface ActionContext {
  workflowId: string
  tenantId: string
  userId?: string
  correlationId?: string
}
```

### Signal Types

```ts
interface SignalDefinition {
  type: string
  payload: unknown
}

interface SignalEvent extends WorkflowEvent {
  type: `signal:${string}`
}
```

## Factories

### createWorkflow()

Create a workflow definition.

```ts
function createWorkflow<State>(
  options: CreateWorkflowOptions<State>
): WorkflowDefinition<State>

interface CreateWorkflowOptions<State> {
  name: string
  version: number
  initialState: State
  reducer: ReducerFn<State>
  reactors: ReactorMap<State>
  snapshotConfig?: SnapshotConfig
}

interface SnapshotConfig {
  enabled: boolean
  interval: number
}
```

**Example:**

```ts
import { createWorkflow } from '@eventflow/core'

const myWorkflow = createWorkflow({
  name: 'my-workflow',
  version: 1,
  initialState: { count: 0 },
  reducer: (state, event) => {
    if (event.type === 'INCREMENTED') {
      return { count: state.count + 1 }
    }
    return state
  },
  reactors: {
    INCREMENTED: (event, state) => {
      if (state.count >= 5) return [emit('THRESHOLD_REACHED', {})]
      return []
    },
  },
})
```

### defineAction()

Define a validated action.

```ts
function defineAction(options: DefineActionOptions): ActionDefinition

interface DefineActionOptions {
  name: string
  schema: ZodSchema
  toEvent: (payload: unknown) => WorkflowEvent
}
```

**Example:**

```ts
import { defineAction } from '@eventflow/core'
import { z } from 'zod'

const placeOrder = defineAction({
  name: 'placeOrder',
  schema: z.object({
    orderId: z.string(),
    items: z.array(z.object({ sku: z.string(), quantity: z.number() })),
  }),
  toEvent: (payload) => ({
    type: 'ORDER_PLACED',
    payload,
  }),
})
```

## Effect Builders

### emit()

```ts
function emit(type: string, payload: unknown, options?: EmitOptions): EmitEffect
```

### schedule()

```ts
function schedule(type: string, options: ScheduleOptions): ScheduleEffect
```

### retry()

```ts
function retry(options?: RetryOptions): RetryEffect
```

### action()

```ts
function action(workflowName: string, action: WorkflowEvent): ActionEffect
```

### signal.wait()

```ts
function signal.wait(signalType: string, options?: SignalWaitOptions): SignalWaitEffect
```

### pause()

```ts
function pause(): PauseEffect
```

### log()

```ts
function log(level: LogLevel, message: string): LogEffect
```

### noop()

```ts
function noop(): NoopEffect
```

## Errors

```ts
class EventFlowError extends Error {
  code: string
}

class ValidationError extends EventFlowError {}
class DeterminismError extends EventFlowError {}
class ConcurrencyError extends EventFlowError {}
class ReactorError extends EventFlowError {}
```
