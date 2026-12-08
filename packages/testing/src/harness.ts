import type { WorkflowDefinition, EventEnvelope, NewEvent, Effect, ReactorContext } from '@eventflow/core'
import { replayWorkflow, executeReactors } from '@eventflow/runtime'
import { createInMemoryStore, type InMemoryEventStore } from './in-memory-store.js'

export interface TestHarness<TState> {
  given(...events: NewEvent[]): TestHarness<TState>
  when(event: NewEvent): Promise<WhenResult<TState>>
  getState(): TState
  getEvents(): EventEnvelope[]
  store: InMemoryEventStore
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
      const ctx: ReactorContext = { workflowId, tenantId: 'test-tenant', isReplay: false }
      const { effects } = await executeReactors(workflow.reactors, envelope, state, ctx)

      const emitEvents = effects
        .filter((e): e is Extract<Effect, { type: 'emit' }> => e.type === 'emit')
        .map((e) => ({
          type: e.eventType,
          payload: e.payload as Record<string, unknown>,
          causationId: envelope.id,
        }))
      if (emitEvents.length > 0) { store.append(workflowId, emitEvents) }

      return { state: deriveState(), effects, events: store.load(workflowId) }
    },
    getState() { return deriveState() },
    getEvents() { return store.load(workflowId) },
    store,
    reset() { store.clear() },
  }
  return harness
}
