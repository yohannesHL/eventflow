import type { WorkflowDefinition, ReducerFn, ReactorMap } from './types/index.js'
import type { z } from 'zod'

export interface CreateWorkflowOptions<TState> {
  readonly name: string
  readonly version: number
  readonly initialState: TState
  readonly schema?: {
    readonly state?: z.ZodType<TState>
    readonly events?: Record<string, z.ZodType>
  }
  readonly reducer: ReducerFn<TState>
  readonly reactors: ReactorMap<TState>
}

export function createWorkflow<TState>(
  options: CreateWorkflowOptions<TState>,
): WorkflowDefinition<TState> {
  if (!options.name || typeof options.name !== 'string') {
    throw new Error('Workflow name must be a non-empty string')
  }
  if (!Number.isInteger(options.version) || options.version < 1) {
    throw new Error('Workflow version must be a positive integer')
  }

  const definition: WorkflowDefinition<TState> = {
    name: options.name,
    version: options.version,
    initialState: options.initialState,
    schema: options.schema,
    reducer: options.reducer,
    reactors: options.reactors,
  }

  return Object.freeze(definition)
}
