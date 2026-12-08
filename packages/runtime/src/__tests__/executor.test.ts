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
