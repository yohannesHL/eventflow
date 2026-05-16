import { describe, it, expect } from 'vitest'
import { createUpcasterPipeline } from '../upcaster.js'

describe('createUpcasterPipeline()', () => {
  it('should return event unchanged if no upcasters match', () => {
    const pipeline = createUpcasterPipeline([])
    const event = { type: 'TEST', version: 1, payload: { a: 1 } }
    const result = pipeline.upcast(event)
    expect(result).toEqual(event)
  })

  it('should upcast from v1 to v2', () => {
    const pipeline = createUpcasterPipeline([
      {
        eventType: 'USER_CREATED',
        fromVersion: 1,
        toVersion: 2,
        transform: (payload) => ({
          ...payload,
          displayName: (payload as { name: string }).name,
        }),
      },
    ])
    const event = { type: 'USER_CREATED', version: 1, payload: { name: 'Alice' } }
    const result = pipeline.upcast(event)
    expect(result.version).toBe(2)
    expect(result.payload).toEqual({ name: 'Alice', displayName: 'Alice' })
  })

  it('should chain multiple upcasters', () => {
    const pipeline = createUpcasterPipeline([
      {
        eventType: 'ORDER',
        fromVersion: 1,
        toVersion: 2,
        transform: (payload) => ({ ...payload, currency: 'USD' }),
      },
      {
        eventType: 'ORDER',
        fromVersion: 2,
        toVersion: 3,
        transform: (payload) => ({ ...payload, taxIncluded: false }),
      },
    ])
    const event = { type: 'ORDER', version: 1, payload: { amount: 100 } }
    const result = pipeline.upcast(event)
    expect(result.version).toBe(3)
    expect(result.payload).toEqual({ amount: 100, currency: 'USD', taxIncluded: false })
  })

  it('should only apply upcasters for matching event type', () => {
    const pipeline = createUpcasterPipeline([
      {
        eventType: 'A',
        fromVersion: 1,
        toVersion: 2,
        transform: (payload) => ({ ...payload, upgraded: true }),
      },
    ])
    const event = { type: 'B', version: 1, payload: { x: 1 } }
    const result = pipeline.upcast(event)
    expect(result).toEqual(event)
  })

  it('should start from the correct version', () => {
    const pipeline = createUpcasterPipeline([
      {
        eventType: 'X',
        fromVersion: 1,
        toVersion: 2,
        transform: (payload) => ({ ...payload, v2: true }),
      },
      {
        eventType: 'X',
        fromVersion: 2,
        toVersion: 3,
        transform: (payload) => ({ ...payload, v3: true }),
      },
    ])
    const event = { type: 'X', version: 2, payload: { original: true } }
    const result = pipeline.upcast(event)
    expect(result.version).toBe(3)
    expect(result.payload).toEqual({ original: true, v3: true })
    expect(result.payload).not.toHaveProperty('v2')
  })
})
