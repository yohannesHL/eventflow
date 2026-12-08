import { describe, it, expect } from 'vitest'
import { z } from 'zod'
import { defineEvents } from '../schema.js'

describe('defineEvents()', () => {
  it('should create an event schema registry', () => {
    const events = defineEvents({
      VALIDATION_REQUESTED: {
        version: 1,
        schema: z.object({ experimentId: z.string() }),
      },
      VALIDATION_COMPLETED: {
        version: 1,
        schema: z.object({ score: z.number() }),
      },
    })
    expect(events.types).toContain('VALIDATION_REQUESTED')
    expect(events.types).toContain('VALIDATION_COMPLETED')
    expect(events.getSchema('VALIDATION_REQUESTED')).toBeDefined()
  })

  it('should return the version for an event type', () => {
    const events = defineEvents({
      USER_CREATED: { version: 2, schema: z.object({ name: z.string() }) },
    })
    expect(events.getVersion('USER_CREATED')).toBe(2)
  })

  it('should throw for unknown event type', () => {
    const events = defineEvents({
      A: { version: 1, schema: z.object({}) },
    })
    expect(() => events.getSchema('UNKNOWN')).toThrow('Unknown event type: UNKNOWN')
  })

  it('should freeze the registry', () => {
    const events = defineEvents({
      A: { version: 1, schema: z.object({}) },
    })
    expect(Object.isFrozen(events)).toBe(true)
  })
})
