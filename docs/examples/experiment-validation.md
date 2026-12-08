# Experiment Validation Example

This example shows how to build an AI-powered experiment validation workflow.

## Overview

The workflow:
1. Accepts a experiment hypothesis
2. Dispatches AI agents to score it across dimensions
3. Aggregates scores into a final recommendation
4. Requests human review if needed
5. Approves or rejects based on review

## Workflow Definition

```ts
import { createWorkflow, emit, schedule } from '@eventflow/core'

interface ExperimentState {
  status: 'pending' | 'validating' | 'scoring' | 'awaiting_review' | 'approved' | 'rejected'
  experimentId: string | null
  hypothesis: string | null
  scores: Array<{ dimension: string; score: number; reasoning: string }>
  finalScore: number | null
  recommendation: string | null
  validator: string | null
}

export const experimentValidation = createWorkflow<ExperimentState>({
  name: 'experiment-validation',
  version: 1,
  initialState: {
    status: 'pending',
    experimentId: null,
    hypothesis: null,
    scores: [],
    finalScore: null,
    recommendation: null,
    validator: null,
  },
  
  reducer: (state, event) => {
    const p = event.payload as Record<string, unknown>
    
    switch (event.type) {
      case 'VALIDATION_REQUESTED':
        return { 
          ...state, 
          status: 'validating', 
          experimentId: p.experimentId as string, 
          hypothesis: p.hypothesis as string 
        }
      
      case 'VALIDATION_SCORE_RECEIVED':
        return {
          ...state,
          status: 'scoring',
          scores: [...state.scores, {
            dimension: p.dimension as string,
            score: p.score as number,
            reasoning: p.reasoning as string,
          }],
        }
      
      case 'VALIDATION_COMPLETED':
        return {
          ...state,
          status: 'awaiting_review',
          finalScore: p.finalScore as number,
          recommendation: p.recommendation as string,
        }
      
      case 'VALIDATION_APPROVED':
        return { ...state, status: 'approved' }
      
      case 'VALIDATION_REJECTED':
        return { ...state, status: 'rejected' }
      
      default:
        return state
    }
  },
  
  reactors: {
    VALIDATION_REQUESTED: () => [
      emit('VALIDATION_STARTED', { validator: 'gpt-4' }),
      schedule('VALIDATION_TIMEOUT', { delay: '1h' }),
    ],
    
    VALIDATION_SCORE_RECEIVED: (event, state) => {
      if (state.scores.length >= 2) {
        const avg = state.scores.reduce((sum, s) => sum + s.score, 0) / state.scores.length
        const recommendation = avg >= 70 ? 'proceed' : avg >= 40 ? 'pivot' : 'abandon'
        return [emit('VALIDATION_COMPLETED', { finalScore: Math.round(avg), recommendation })]
      }
      return []
    },
    
    VALIDATION_COMPLETED: () => [
      emit('HUMAN_REVIEW_REQUESTED', { reason: 'AI validation complete' }),
    ],
    
    'signal:HUMAN_APPROVED': (event) => [
      emit('VALIDATION_APPROVED', { approvedBy: event.payload.approvedBy }),
    ],
  },
})
```

## Running the Example

```bash
cd apps/examples/experiment-validation
pnpm install
pnpm start
```

## Testing

```ts
import { describe, it, expect } from 'vitest'
import { createTestHarness } from '@eventflow/testing'
import { experimentValidation } from './workflow.js'

describe('Experiment Validation', () => {
  it('should complete validation with scores', async () => {
    const harness = createTestHarness(experimentValidation)
    
    await harness
      .given([])
      .when({
        type: 'VALIDATION_REQUESTED',
        payload: { experimentId: 'exp-1', hypothesis: 'AI will replace all jobs' },
      })
    
    expect(harness.state.status).toBe('validating')
    
    await harness.when({
      type: 'VALIDATION_SCORE_RECEIVED',
      payload: { dimension: 'feasibility', score: 75, reasoning: 'Technically feasible' },
    })
    
    await harness.when({
      type: 'VALIDATION_SCORE_RECEIVED',
      payload: { dimension: 'desirability', score: 65, reasoning: 'Market demand exists' },
    })
    
    expect(harness.state.status).toBe('awaiting_review')
    expect(harness.state.finalScore).toBe(70)
    expect(harness.state.recommendation).toBe('proceed')
  })
})
```
