import { describe, it, expect } from 'vitest'
import { parseCron, getNextRun } from '../cron.js'

describe('parseCron()', () => {
  it('should parse * * * * *', () => {
    const fields = parseCron('* * * * *')
    expect(fields.minute).toHaveLength(60)
    expect(fields.hour).toHaveLength(24)
  })
  it('should parse 0 * * * *', () => {
    const fields = parseCron('0 * * * *')
    expect(fields.minute).toEqual([0])
  })
  it('should parse */5 * * * *', () => {
    const fields = parseCron('*/5 * * * *')
    expect(fields.minute).toEqual([0, 5, 10, 15, 20, 25, 30, 35, 40, 45, 50, 55])
  })
  it('should throw for invalid expression', () => {
    expect(() => parseCron('* *')).toThrow('Invalid cron expression')
  })
})

describe('getNextRun()', () => {
  it('should find next run for every minute', () => {
    const after = new Date('2026-01-01T00:00:00Z')
    const next = getNextRun('* * * * *', after)
    expect(next.getTime()).toBe(new Date('2026-01-01T00:01:00Z').getTime())
  })
  it('should find next run for specific minute', () => {
    const after = new Date('2026-01-01T00:00:00Z')
    const next = getNextRun('30 * * * *', after)
    expect(next.getMinutes()).toBe(30)
  })
})
