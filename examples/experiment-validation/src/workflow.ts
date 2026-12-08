import { createWorkflow, emit, schedule } from '@eventflow/core'
import type { EventEnvelope } from '@eventflow/core'

export interface ExperimentState {
  status: 'pending' | 'validating' | 'scoring' | 'awaiting_review' | 'approved' | 'rejected' | 'timed_out'
  experimentId: string | null
  hypothesis: string | null
  scores: Array<{ dimension: string; score: number; reasoning: string }>
  finalScore: number | null
  recommendation: string | null
  validator: string | null
}

const initialState: ExperimentState = {
  status: 'pending',
  experimentId: null,
  hypothesis: null,
  scores: [],
  finalScore: null,
  recommendation: null,
  validator: null,
}

const reducer = (state: ExperimentState, event: EventEnvelope): ExperimentState => {
  const p = event.payload as Record<string, unknown>
  
  switch (event.type) {
    case 'VALIDATION_REQUESTED':
      return { ...state, status: 'validating', experimentId: p.experimentId as string, hypothesis: p.hypothesis as string }
    case 'VALIDATION_STARTED':
      return { ...state, validator: p.validator as string }
    case 'VALIDATION_SCORE_RECEIVED':
      return {
        ...state,
        status: 'scoring',
        scores: [...state.scores, { dimension: p.dimension as string, score: p.score as number, reasoning: p.reasoning as string }],
      }
    case 'VALIDATION_COMPLETED':
      return { ...state, status: 'awaiting_review', finalScore: p.finalScore as number, recommendation: p.recommendation as string }
    case 'HUMAN_REVIEW_REQUESTED':
      return { ...state, status: 'awaiting_review' }
    case 'VALIDATION_APPROVED':
      return { ...state, status: 'approved' }
    case 'VALIDATION_REJECTED':
      return { ...state, status: 'rejected' }
    case 'VALIDATION_TIMEOUT':
      return { ...state, status: 'timed_out' }
    default:
      return state
  }
}

export const experimentValidation = createWorkflow<ExperimentState>({
  name: 'experiment-validation',
  version: 1,
  initialState,
  reducer,
  reactors: {
    VALIDATION_REQUESTED: () => [
      emit('VALIDATION_STARTED', { validator: 'gpt-4', startedAt: new Date().toISOString() }),
      schedule('VALIDATION_TIMEOUT', { delay: '1h' }),
    ],
    VALIDATION_SCORE_RECEIVED: (_event, state) => {
      if (state.scores.length >= 2) {
        const allScores = [...state.scores, { score: (_event.payload as Record<string, unknown>).score as number }]
        const avg = allScores.reduce((sum, s) => sum + s.score, 0) / allScores.length
        const recommendation = avg >= 70 ? 'proceed' : avg >= 40 ? 'pivot' : 'abandon'
        return [emit('VALIDATION_COMPLETED', { finalScore: Math.round(avg), recommendation })]
      }
      return []
    },
    VALIDATION_COMPLETED: () => [
      emit('HUMAN_REVIEW_REQUESTED', { reason: 'AI validation complete, awaiting human review' }),
    ],
    'signal:HUMAN_APPROVED': (event) => [
      emit('VALIDATION_APPROVED', { approvedBy: (event.payload as Record<string, unknown>).approvedBy ?? 'unknown' }),
    ],
  },
})
