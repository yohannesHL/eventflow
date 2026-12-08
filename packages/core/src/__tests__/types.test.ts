import { describe, it, expect, expectTypeOf } from 'vitest'
import type {
  Effect,
  EmitEffect,
  ScheduleEffect,
  RetryEffect,
  ActionEffect,
  SignalWaitEffect,
  PauseEffect,
  LogEffect,
  NoopEffect,
  BackoffStrategy,
  LogLevel,
  WorkflowEvent,
  EventEnvelope,
  EventMetadata,
  ActionDefinition,
  ActionContext,
  ReactorFn,
  ReactorMap,
  ReactorContext,
  WorkflowDefinition,
  WorkflowStatus,
  SignalDefinition,
} from '../types/index.js'
import { EventFlowError, ValidationError, DeterminismError, ConcurrencyError } from '../errors.js'

describe('Effect types', () => {
  it('should create a valid EmitEffect', () => {
    const effect: EmitEffect = { type: 'emit', eventType: 'TEST', payload: { foo: 'bar' } }
    expect(effect.type).toBe('emit')
    expect(effect.eventType).toBe('TEST')
  })

  it('should create a valid ScheduleEffect', () => {
    const effect: ScheduleEffect = { type: 'schedule', eventType: 'TIMEOUT', delay: '1h', payload: {} }
    expect(effect.type).toBe('schedule')
    expect(effect.delay).toBe('1h')
  })

  it('should create a valid RetryEffect', () => {
    const effect: RetryEffect = { type: 'retry', maxAttempts: 3, backoff: 'exponential' }
    expect(effect.type).toBe('retry')
    expect(effect.backoff).toBe('exponential')
  })

  it('should create a valid SignalWaitEffect', () => {
    const effect: SignalWaitEffect = { type: 'signal.wait', signalName: 'APPROVED', timeout: '7d' }
    expect(effect.type).toBe('signal.wait')
  })

  it('should create a valid PauseEffect', () => {
    const effect: PauseEffect = { type: 'pause', reason: 'awaiting approval' }
    expect(effect.type).toBe('pause')
  })

  it('should create a valid ActionEffect', () => {
    const effect: ActionEffect = { type: 'action', name: 'DoSomething', payload: {} }
    expect(effect.type).toBe('action')
  })

  it('should create a valid LogEffect', () => {
    const effect: LogEffect = { type: 'log', level: 'info', message: 'hello' }
    expect(effect.type).toBe('log')
  })

  it('should create a valid NoopEffect', () => {
    const effect: NoopEffect = { type: 'noop' }
    expect(effect.type).toBe('noop')
  })

  it('Effect union should accept all effect types', () => {
    const effects: Effect[] = [
      { type: 'emit', eventType: 'A', payload: {} },
      { type: 'schedule', eventType: 'B', delay: '5m' },
      { type: 'retry', maxAttempts: 3, backoff: 'fixed' },
      { type: 'action', name: 'C', payload: {} },
      { type: 'signal.wait', signalName: 'D' },
      { type: 'pause', reason: 'test' },
      { type: 'log', level: 'warn', message: 'test' },
      { type: 'noop' },
    ]
    expect(effects).toHaveLength(8)
  })
})

describe('Event types', () => {
  it('should create a valid EventEnvelope', () => {
    const event: EventEnvelope = {
      id: '123e4567-e89b-12d3-a456-426614174000',
      workflowId: '123e4567-e89b-12d3-a456-426614174001',
      tenantId: '123e4567-e89b-12d3-a456-426614174002',
      type: 'VALIDATION_REQUESTED',
      version: 1,
      sequence: 1,
      globalSequence: 100,
      payload: { experimentId: 'exp-1' },
      metadata: {},
      causationId: null,
      correlationId: null,
      createdAt: new Date(),
    }
    expect(event.type).toBe('VALIDATION_REQUESTED')
    expect(event.sequence).toBe(1)
  })
})

describe('Workflow types', () => {
  it('should accept all valid workflow statuses', () => {
    const statuses: WorkflowStatus[] = ['created', 'running', 'paused', 'completed', 'failed', 'cancelled']
    expect(statuses).toHaveLength(6)
  })
})

describe('Error hierarchy', () => {
  it('EventFlowError is an Error', () => {
    const err = new EventFlowError('test')
    expect(err).toBeInstanceOf(Error)
    expect(err.name).toBe('EventFlowError')
  })

  it('ValidationError extends EventFlowError', () => {
    const err = new ValidationError('bad input')
    expect(err).toBeInstanceOf(EventFlowError)
    expect(err.name).toBe('ValidationError')
  })

  it('DeterminismError extends EventFlowError', () => {
    const err = new DeterminismError('non-deterministic reducer')
    expect(err).toBeInstanceOf(EventFlowError)
    expect(err.name).toBe('DeterminismError')
  })

  it('ConcurrencyError extends EventFlowError', () => {
    const err = new ConcurrencyError('sequence conflict')
    expect(err).toBeInstanceOf(EventFlowError)
    expect(err.name).toBe('ConcurrencyError')
  })
})
