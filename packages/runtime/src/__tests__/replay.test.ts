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
