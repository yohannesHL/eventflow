export interface SignalDefinition {
  readonly name: string
  readonly timeout?: string
}

export interface SignalEvent {
  readonly signalName: string
  readonly payload: unknown
  readonly sentAt: Date
}
