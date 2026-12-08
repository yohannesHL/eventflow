export class EventFlowError extends Error {
  constructor(message: string) {
    super(message)
    this.name = 'EventFlowError'
  }
}

export class ValidationError extends EventFlowError {
  constructor(message: string) {
    super(message)
    this.name = 'ValidationError'
  }
}

export class DeterminismError extends EventFlowError {
  constructor(message: string) {
    super(message)
    this.name = 'DeterminismError'
  }
}

export class ConcurrencyError extends EventFlowError {
  constructor(message: string) {
    super(message)
    this.name = 'ConcurrencyError'
  }
}

export class ReactorError extends EventFlowError {
  readonly reactorName: string
  readonly eventType: string
  readonly cause: unknown

  constructor(reactorName: string, eventType: string, cause: unknown) {
    super(`Reactor '${reactorName}' failed on event '${eventType}': ${cause}`)
    this.name = 'ReactorError'
    this.reactorName = reactorName
    this.eventType = eventType
    this.cause = cause
  }
}
