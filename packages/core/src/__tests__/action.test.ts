import { describe, it, expect } from 'vitest'
import { z } from 'zod'
import { defineAction } from '../action.js'

describe('defineAction()', () => {
  it('should create an action definition', () => {
    const action = defineAction({
      name: 'AddValue',
      schema: z.object({ value: z.string() }),
      toEvents: (payload) => [{ type: 'VALUE_ADDED', payload }],
    })
    expect(action.name).toBe('AddValue')
    expect(typeof action.toEvents).toBe('function')
  })

  it('should freeze the returned definition', () => {
    const action = defineAction({
      name: 'Test',
      schema: z.object({}),
      toEvents: () => [],
    })
    expect(Object.isFrozen(action)).toBe(true)
  })

  it('should throw if name is empty', () => {
    expect(() =>
      defineAction({
        name: '',
        schema: z.object({}),
        toEvents: () => [],
      }),
    ).toThrow('Action name must be a non-empty string')
  })

  it('should accept an optional validate function', () => {
    const action = defineAction({
      name: 'WithValidation',
      schema: z.object({ amount: z.number() }),
      validate: (payload, ctx) => {
        if (payload.amount <= 0) throw new Error('Amount must be positive')
      },
      toEvents: (payload) => [{ type: 'AMOUNT_SET', payload }],
    })
    expect(action.validate).toBeDefined()
  })

  it('toEvents should produce events from payload', () => {
    const action = defineAction({
      name: 'CreateUser',
      schema: z.object({ name: z.string(), email: z.string() }),
      toEvents: (payload) => [
        { type: 'USER_CREATED', payload: { name: payload.name } },
        { type: 'EMAIL_SET', payload: { email: payload.email } },
      ],
    })
    const events = action.toEvents(
      { name: 'Alice', email: 'alice@example.com' },
      { state: {}, workflowId: 'w1', tenantId: 't1' },
    )
    expect(events).toHaveLength(2)
    expect(events[0]!.type).toBe('USER_CREATED')
    expect(events[1]!.type).toBe('EMAIL_SET')
  })
})
