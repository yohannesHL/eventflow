import { describe, it, expect } from 'vitest'
import { z } from 'zod'
import { defineEvents } from '../schema.js'
import { validateEventPayload } from '../validate.js'

const events = defineEvents({
  USER_CREATED: { version: 1, schema: z.object({ name: z.string(), email: z.string().email() }) },
})

describe('validateEventPayload()', () => {
  it('should return parsed payload for valid data', () => {
    const result = validateEventPayload(events, 'USER_CREATED', { name: 'Alice', email: 'alice@example.com' })
    expect(result).toEqual({ name: 'Alice', email: 'alice@example.com' })
  })

  it('should throw for invalid payload', () => {
    expect(() => validateEventPayload(events, 'USER_CREATED', { name: 123 })).toThrow()
  })

  it('should throw for unknown event type', () => {
    expect(() => validateEventPayload(events, 'UNKNOWN', {})).toThrow('Unknown event type: UNKNOWN')
  })

  it('should strip extra fields', () => {
    const result = validateEventPayload(events, 'USER_CREATED', {
      name: 'Alice',
      email: 'alice@example.com',
      extra: 'field',
    })
    expect(result).not.toHaveProperty('extra')
  })
})
