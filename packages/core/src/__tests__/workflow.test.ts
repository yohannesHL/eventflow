import { describe, it, expect } from 'vitest'
import { z } from 'zod'
import { createWorkflow } from '../workflow.js'
import { emit } from '../effects.js'
import type { EventEnvelope } from '../types/index.js'

const TestEventSchema = z.object({ value: z.string() })

interface TestState {
  status: string
  values: string[]
}

const testReducer = (state: TestState, event: EventEnvelope): TestState => {
  switch (event.type) {
    case 'VALUE_ADDED':
      return { ...state, values: [...state.values, (event.payload as { value: string }).value] }
    case 'COMPLETED':
      return { ...state, status: 'completed' }
    default:
      return state
  }
}

describe('createWorkflow()', () => {
  it('should create a workflow definition', () => {
    const workflow = createWorkflow({
      name: 'test-workflow',
      version: 1,
      initialState: { status: 'pending', values: [] } as TestState,
      reducer: testReducer,
      reactors: {},
    })
    expect(workflow.name).toBe('test-workflow')
    expect(workflow.version).toBe(1)
    expect(workflow.initialState).toEqual({ status: 'pending', values: [] })
    expect(typeof workflow.reducer).toBe('function')
  })

  it('should freeze the returned definition', () => {
    const workflow = createWorkflow({
      name: 'test',
      version: 1,
      initialState: { status: 'pending', values: [] } as TestState,
      reducer: testReducer,
      reactors: {},
    })
    expect(Object.isFrozen(workflow)).toBe(true)
  })

  it('should throw if name is empty', () => {
    expect(() =>
      createWorkflow({
        name: '',
        version: 1,
        initialState: {},
        reducer: (s) => s,
        reactors: {},
      }),
    ).toThrow('Workflow name must be a non-empty string')
  })

  it('should throw if version is not a positive integer', () => {
    expect(() =>
      createWorkflow({
        name: 'test',
        version: 0,
        initialState: {},
        reducer: (s) => s,
        reactors: {},
      }),
    ).toThrow('Workflow version must be a positive integer')
  })

  it('should accept reactors', () => {
    const workflow = createWorkflow({
      name: 'with-reactors',
      version: 1,
      initialState: { status: 'pending', values: [] } as TestState,
      reducer: testReducer,
      reactors: {
        VALUE_ADDED: (_event, _state) => [emit('COMPLETED', {})],
      },
    })
    expect(workflow.reactors).toHaveProperty('VALUE_ADDED')
  })

  it('should accept optional Zod schemas', () => {
    const StateSchema = z.object({ status: z.string(), values: z.array(z.string()) })
    const workflow = createWorkflow({
      name: 'with-schema',
      version: 1,
      initialState: { status: 'pending', values: [] },
      schema: {
        state: StateSchema,
        events: { VALUE_ADDED: TestEventSchema },
      },
      reducer: testReducer,
      reactors: {},
    })
    expect(workflow.schema?.state).toBeDefined()
    expect(workflow.schema?.events).toHaveProperty('VALUE_ADDED')
  })
})
