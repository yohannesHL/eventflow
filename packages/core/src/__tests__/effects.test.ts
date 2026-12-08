import { describe, it, expect } from 'vitest'
import { emit, schedule, retry, action, signal, pause, log, noop } from '../effects.js'
import type { Effect } from '../types/index.js'

describe('emit()', () => {
  it('should create an EmitEffect', () => {
    const effect = emit('USER_CREATED', { userId: '123' })
    expect(effect).toEqual({ type: 'emit', eventType: 'USER_CREATED', payload: { userId: '123' } })
  })
})

describe('schedule()', () => {
  it('should create a ScheduleEffect with delay', () => {
    const effect = schedule('TIMEOUT', { delay: '1h' })
    expect(effect).toEqual({ type: 'schedule', eventType: 'TIMEOUT', delay: '1h', payload: undefined })
  })

  it('should create a ScheduleEffect with payload', () => {
    const effect = schedule('REMINDER', { delay: '24h', payload: { msg: 'check in' } })
    expect(effect).toEqual({
      type: 'schedule',
      eventType: 'REMINDER',
      delay: '24h',
      payload: { msg: 'check in' },
    })
  })
})

describe('retry()', () => {
  it('should create a RetryEffect with defaults', () => {
    const effect = retry({ maxAttempts: 3 })
    expect(effect).toEqual({ type: 'retry', maxAttempts: 3, backoff: 'exponential' })
  })

  it('should allow overriding backoff', () => {
    const effect = retry({ maxAttempts: 5, backoff: 'fixed' })
    expect(effect).toEqual({ type: 'retry', maxAttempts: 5, backoff: 'fixed' })
  })
})

describe('action()', () => {
  it('should create an ActionEffect', () => {
    const effect = action('ProcessPayment', { amount: 100 })
    expect(effect).toEqual({ type: 'action', name: 'ProcessPayment', payload: { amount: 100 } })
  })
})

describe('signal', () => {
  it('signal.wait() should create a SignalWaitEffect', () => {
    const effect = signal.wait('HUMAN_APPROVED')
    expect(effect).toEqual({ type: 'signal.wait', signalName: 'HUMAN_APPROVED', timeout: undefined })
  })

  it('signal.wait() should accept a timeout', () => {
    const effect = signal.wait('HUMAN_APPROVED', '7d')
    expect(effect).toEqual({ type: 'signal.wait', signalName: 'HUMAN_APPROVED', timeout: '7d' })
  })
})

describe('pause()', () => {
  it('should create a PauseEffect', () => {
    const effect = pause('awaiting approval')
    expect(effect).toEqual({ type: 'pause', reason: 'awaiting approval' })
  })
})

describe('log()', () => {
  it('should create a LogEffect', () => {
    const effect = log('info', 'workflow started')
    expect(effect).toEqual({ type: 'log', level: 'info', message: 'workflow started' })
  })
})

describe('noop()', () => {
  it('should create a NoopEffect', () => {
    const effect = noop()
    expect(effect).toEqual({ type: 'noop' })
  })
})

describe('composability', () => {
  it('all builders return Effect-compatible types', () => {
    const effects: Effect[] = [
      emit('A', {}),
      schedule('B', { delay: '1m' }),
      retry({ maxAttempts: 1 }),
      action('C', {}),
      signal.wait('D'),
      pause('E'),
      log('debug', 'F'),
      noop(),
    ]
    expect(effects).toHaveLength(8)
  })
})
