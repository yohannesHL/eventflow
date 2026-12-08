export type BackoffStrategy = 'fixed' | 'linear' | 'exponential'
export type LogLevel = 'debug' | 'info' | 'warn' | 'error'

export interface EmitEffect {
  readonly type: 'emit'
  readonly eventType: string
  readonly payload: unknown
}

export interface ScheduleEffect {
  readonly type: 'schedule'
  readonly eventType: string
  readonly delay: string
  readonly payload?: unknown
}

export interface RetryEffect {
  readonly type: 'retry'
  readonly maxAttempts: number
  readonly backoff: BackoffStrategy
}

export interface ActionEffect {
  readonly type: 'action'
  readonly name: string
  readonly payload: unknown
}

export interface SignalWaitEffect {
  readonly type: 'signal.wait'
  readonly signalName: string
  readonly timeout?: string
}

export interface PauseEffect {
  readonly type: 'pause'
  readonly reason: string
}

export interface LogEffect {
  readonly type: 'log'
  readonly level: LogLevel
  readonly message: string
}

export interface NoopEffect {
  readonly type: 'noop'
}

export type Effect =
  | EmitEffect
  | ScheduleEffect
  | RetryEffect
  | ActionEffect
  | SignalWaitEffect
  | PauseEffect
  | LogEffect
  | NoopEffect
