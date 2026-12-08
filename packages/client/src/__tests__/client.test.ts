import { describe, it, expect } from 'vitest'
import { createClient } from '../client.js'
import type { WorkflowDefinition } from '@eventflow/core'

describe('createClient() type check', () => {
  it('should create a client with correct type shape', () => {
    type TestState = { count: number }
    const mockDef: WorkflowDefinition<TestState> = {
      name: 'test',
      version: 1,
      initialState: { count: 0 },
      reducer: (s) => s,
      reactors: {},
    }
    expect(typeof createClient).toBe('function')
    expect(createClient.length).toBe(2)
  })
})
