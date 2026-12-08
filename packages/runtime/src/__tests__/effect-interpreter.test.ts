import { describe, it, expect, vi } from 'vitest'
import { interpretEffects, type EffectHandlers } from '../effect-interpreter.js'
import type { Effect } from '@eventflow/core'

describe('interpretEffects()', () => {
  it('should handle emit effects', async () => {
    const onEmit = vi.fn()
    const handlers: EffectHandlers = { onEmit, onSchedule: vi.fn(), onAction: vi.fn(), onPause: vi.fn(), onLog: vi.fn() }
    const effects: Effect[] = [{ type: 'emit', eventType: 'DONE', payload: { result: 42 } }]

    await interpretEffects(effects, handlers)
    expect(onEmit).toHaveBeenCalledWith('DONE', { result: 42 })
  })

  it('should handle schedule effects', async () => {
    const onSchedule = vi.fn()
    const handlers: EffectHandlers = { onEmit: vi.fn(), onSchedule, onAction: vi.fn(), onPause: vi.fn(), onLog: vi.fn() }
    const effects: Effect[] = [{ type: 'schedule', eventType: 'TIMEOUT', delay: '1h', payload: {} }]

    await interpretEffects(effects, handlers)
    expect(onSchedule).toHaveBeenCalledWith('TIMEOUT', '1h', {})
  })

  it('should handle pause effects', async () => {
    const onPause = vi.fn()
    const handlers: EffectHandlers = { onEmit: vi.fn(), onSchedule: vi.fn(), onAction: vi.fn(), onPause, onLog: vi.fn() }
    const effects: Effect[] = [{ type: 'pause', reason: 'waiting for approval' }]

    await interpretEffects(effects, handlers)
    expect(onPause).toHaveBeenCalledWith('waiting for approval')
  })

  it('should process multiple effects in order', async () => {
    const order: string[] = []
    const handlers: EffectHandlers = {
      onEmit: vi.fn(async () => { order.push('emit') }),
      onSchedule: vi.fn(async () => { order.push('schedule') }),
      onAction: vi.fn(async () => { order.push('action') }),
      onPause: vi.fn(async () => { order.push('pause') }),
      onLog: vi.fn(async () => { order.push('log') }),
    }
    const effects: Effect[] = [
      { type: 'emit', eventType: 'A', payload: {} },
      { type: 'schedule', eventType: 'B', delay: '1m' },
      { type: 'log', level: 'info', message: 'test' },
    ]

    await interpretEffects(effects, handlers)
    expect(order).toEqual(['emit', 'schedule', 'log'])
  })

  it('should skip noop effects', async () => {
    const onEmit = vi.fn()
    const handlers: EffectHandlers = { onEmit, onSchedule: vi.fn(), onAction: vi.fn(), onPause: vi.fn(), onLog: vi.fn() }
    const effects: Effect[] = [{ type: 'noop' }]

    await interpretEffects(effects, handlers)
    expect(onEmit).not.toHaveBeenCalled()
  })
})
