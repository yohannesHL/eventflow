import type { PostgresStore } from '@eventflow/postgres'
import type { WorkflowDefinition } from '@eventflow/core'
import { getTimeline, type TimelineEntry } from './timeline.js'
import { debug, type DebugDump } from './debug.js'
import { dryReplay, type DryReplayResult } from './dry-replay.js'

export interface Observer<TState = unknown> {
  getTimeline(workflowId: string): Promise<TimelineEntry[]>
  debug(workflowId: string): Promise<DebugDump>
  dryReplay(workflowId: string): Promise<DryReplayResult<TState>>
}

export function createObserver<TState>(store: PostgresStore, workflowDef: WorkflowDefinition<TState>): Observer<TState> {
  return {
    getTimeline: (workflowId) => getTimeline(store, workflowId),
    debug: (workflowId) => debug(store, workflowDef, workflowId),
    dryReplay: (workflowId) => dryReplay(store, workflowDef, workflowId),
  }
}
