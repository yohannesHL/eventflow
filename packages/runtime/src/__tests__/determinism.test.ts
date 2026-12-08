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
      return { count: state.count + call }
    }
    const events = [makeEvent('INC', 1)]
    expect(() => assertDeterministic(reducer, { count: 0 }, events)).toThrow('Non-deterministic')
  })
})
