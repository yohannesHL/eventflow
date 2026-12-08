import type {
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
} from './types/index.js'

export function emit(eventType: string, payload: unknown): EmitEffect {
  return { type: 'emit', eventType, payload }
}

export function schedule(
  eventType: string,
  opts: { delay: string; payload?: unknown },
): ScheduleEffect {
  return { type: 'schedule', eventType, delay: opts.delay, payload: opts.payload }
}

export function retry(
  opts: { maxAttempts: number; backoff?: BackoffStrategy },
): RetryEffect {
  return { type: 'retry', maxAttempts: opts.maxAttempts, backoff: opts.backoff ?? 'exponential' }
}

export function action(name: string, payload: unknown): ActionEffect {
  return { type: 'action', name, payload }
}

export const signal = {
  wait(signalName: string, timeout?: string): SignalWaitEffect {
    return { type: 'signal.wait', signalName, timeout }
  },
} as const

export function pause(reason: string): PauseEffect {
  return { type: 'pause', reason }
}

export function log(level: LogLevel, message: string): LogEffect {
  return { type: 'log', level, message }
}

export function noop(): NoopEffect {
  return { type: 'noop' }
}
