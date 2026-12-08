import { createWorkflow, emit, schedule } from '@eventflow/core'
import type { EventEnvelope } from '@eventflow/core'

export interface AgentState {
  status: 'idle' | 'researching' | 'analyzing' | 'awaiting_review' | 'completed' | 'failed'
  task: string | null
  researchResults: Array<{ agentId: string; findings: string; confidence: number }>
  analysis: string | null
  approved: boolean
}

const initialState: AgentState = {
  status: 'idle',
  task: null,
  researchResults: [],
  analysis: null,
  approved: false,
}

const reducer = (state: AgentState, event: EventEnvelope): AgentState => {
  const p = event.payload as Record<string, unknown>
  switch (event.type) {
    case 'TASK_SUBMITTED':
      return { ...state, status: 'researching', task: p.task as string }
    case 'AGENT_RESEARCH_COMPLETED':
      return {
        ...state,
        researchResults: [
          ...state.researchResults,
          { agentId: p.agentId as string, findings: p.findings as string, confidence: p.confidence as number },
        ],
      }
    case 'ANALYSIS_STARTED':
      return { ...state, status: 'analyzing' }
    case 'ANALYSIS_COMPLETED':
      return { ...state, status: 'awaiting_review', analysis: p.analysis as string }
    case 'REVIEW_APPROVED':
      return { ...state, status: 'completed', approved: true }
    case 'REVIEW_REJECTED':
      return { ...state, status: 'failed', approved: false }
    default:
      return state
  }
}

export const aiAgentWorkflow = createWorkflow<AgentState>({
  name: 'ai-agent-research',
  version: 1,
  initialState,
  reducer,
  reactors: {
    TASK_SUBMITTED: () => [
      emit('AGENT_DISPATCHED', { agentId: 'researcher-1', role: 'web-search' }),
      emit('AGENT_DISPATCHED', { agentId: 'researcher-2', role: 'academic-search' }),
      emit('AGENT_DISPATCHED', { agentId: 'researcher-3', role: 'patent-search' }),
      schedule('RESEARCH_TIMEOUT', { delay: '30m' }),
    ],
    AGENT_RESEARCH_COMPLETED: (_event, state) => {
      if (state.researchResults.length >= 2) return [emit('ANALYSIS_STARTED', {})]
      return []
    },
    ANALYSIS_COMPLETED: () => [
      emit('HUMAN_REVIEW_REQUESTED', { reason: 'Analysis complete, awaiting human review' }),
    ],
    'signal:HUMAN_REVIEW': (event) => {
      const p = event.payload as Record<string, unknown>
      if (p.decision === 'approved') return [emit('REVIEW_APPROVED', { approvedBy: p.reviewer })]
      return [emit('REVIEW_REJECTED', { rejectedBy: p.reviewer, reason: p.reason ?? 'No reason given' })]
    },
  },
})
