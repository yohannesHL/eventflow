import { describe, it, expect } from 'vitest'
import { parseDuration } from '../utils.js'

describe('parseDuration()', () => {
  it('should parse milliseconds', () => { expect(parseDuration('500ms')).toBe(500) })
  it('should parse seconds', () => { expect(parseDuration('30s')).toBe(30_000) })
  it('should parse minutes', () => { expect(parseDuration('5m')).toBe(300_000) })
  it('should parse hours', () => { expect(parseDuration('1h')).toBe(3_600_000) })
  it('should parse days', () => { expect(parseDuration('7d')).toBe(604_800_000) })
  it('should throw for invalid format', () => { expect(() => parseDuration('abc')).toThrow('Invalid duration') })
})
