import type { EventEnvelope } from '@eventflow/core'

export type ProjectorFn<TState> = (state: TState, event: EventEnvelope) => TState

export interface ProjectionDefinition<TState = unknown> {
  readonly name: string
  readonly version: number
  readonly init: () => TState
  readonly projectors: Record<string, ProjectorFn<TState>>
}

export interface CreateProjectionOptions<TState> {
  name: string
  version: number
  init: () => TState
  projectors: Record<string, ProjectorFn<TState>>
}

export function createProjection<TState>(options: CreateProjectionOptions<TState>): ProjectionDefinition<TState> {
  if (!options.name) throw new Error('Projection name is required')
  if (!Number.isInteger(options.version) || options.version < 1) throw new Error('Projection version must be a positive integer')
  return Object.freeze({ name: options.name, version: options.version, init: options.init, projectors: options.projectors })
}

export function applyEvent<TState>(projection: ProjectionDefinition<TState>, state: TState, event: EventEnvelope): TState {
  const projector = projection.projectors[event.type]
  if (!projector) return state
  return projector(state, event)
}
