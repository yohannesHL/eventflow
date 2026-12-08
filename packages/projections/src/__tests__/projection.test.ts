import { describe, it, expect } from 'vitest'
import { createProjection, applyEvent } from '../projection.js'
import type { EventEnvelope } from '@eventflow/core'

function makeEvent(type: string, payload: Record<string, unknown>, globalSeq: number): EventEnvelope {
  return {
    id: `evt-${globalSeq}`, workflowId: 'wf-1', tenantId: 't-1',
    type, version: 1, sequence: globalSeq, globalSequence: globalSeq,
    payload, metadata: {}, causationId: null, correlationId: null, createdAt: new Date(),
  }
}

interface DashboardState { totalWorkflows: number; completedCount: number }

describe('createProjection()', () => {
  it('should create a frozen projection definition', () => {
    const projection = createProjection<DashboardState>({
      name: 'dashboard', version: 1,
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
      name: 'dashboard', version: 1,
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
      name: 'dashboard', version: 1,
      init: () => ({ totalWorkflows: 0, completedCount: 0 }),
      projectors: {},
    })
    const state = projection.init()
    const result = applyEvent(projection, state, makeEvent('UNKNOWN', {}, 1))
    expect(result).toEqual(state)
  })
})
