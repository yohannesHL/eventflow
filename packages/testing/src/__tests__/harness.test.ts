import { describe, it, expect } from 'vitest'
import { createTestHarness } from '../harness.js'
import { createWorkflow, emit } from '@eventflow/core'
import type { EventEnvelope } from '@eventflow/core'

interface CounterState { count: number; status: string }

const counterWorkflow = createWorkflow<CounterState>({
  name: 'counter',
  version: 1,
  initialState: { count: 0, status: 'idle' },
  reducer: (state, event) => {
    switch (event.type) {
      case 'INCREMENTED': return { ...state, count: state.count + 1 }
      case 'DECREMENTED': return { ...state, count: state.count - 1 }
      case 'COMPLETED': return { ...state, status: 'completed' }
      default: return state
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
    harness.given({ type: 'INCREMENTED', payload: {} }, { type: 'INCREMENTED', payload: {} })
    expect(harness.getState().count).toBe(2)
  })

  it('when() should apply event and return effects', async () => {
    const harness = createTestHarness(counterWorkflow)
    harness.given({ type: 'INCREMENTED', payload: {} }, { type: 'INCREMENTED', payload: {} })
    const result = await harness.when({ type: 'INCREMENTED', payload: {} })
    expect(result.state.count).toBe(3)
    expect(result.effects).toHaveLength(1)
    expect(result.effects[0]).toEqual(emit('COMPLETED', {}))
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
    harness.given({ type: 'INCREMENTED', payload: {} }).given({ type: 'INCREMENTED', payload: {} })
    expect(harness.getState().count).toBe(2)
  })
})
