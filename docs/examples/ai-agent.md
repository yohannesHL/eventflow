# AI Agent Orchestration Example

This example shows how to orchestrate multiple AI research agents.

## Overview

The workflow:
1. Accepts a research task
2. Dispatches 3 agents (web, academic, patent search)
3. Waits for at least 2 agents to complete
4. Synthesizes findings into analysis
5. Requests human review
6. Approves or rejects

## Workflow Definition

```ts
import { createWorkflow, emit, schedule } from '@eventflow/core'

interface AgentState {
  status: 'idle' | 'researching' | 'analyzing' | 'awaiting_review' | 'completed' | 'failed'
  task: string | null
  researchResults: Array<{ agentId: string; findings: string; confidence: number }>
  analysis: string | null
  approved: boolean
}

export const aiAgentWorkflow = createWorkflow<AgentState>({
  name: 'ai-agent-research',
  version: 1,
  initialState: {
    status: 'idle',
    task: null,
    researchResults: [],
    analysis: null,
    approved: false,
  },
  
  reducer: (state, event) => {
    const p = event.payload as Record<string, unknown>
    
    switch (event.type) {
      case 'TASK_SUBMITTED':
        return { ...state, status: 'researching', task: p.task as string }
      
      case 'AGENT_RESEARCH_COMPLETED':
        return {
          ...state,
          researchResults: [
            ...state.researchResults,
            {
              agentId: p.agentId as string,
              findings: p.findings as string,
              confidence: p.confidence as number,
            },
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
  },
  
  reactors: {
    TASK_SUBMITTED: () => [
      emit('AGENT_DISPATCHED', { agentId: 'researcher-1', role: 'web-search' }),
      emit('AGENT_DISPATCHED', { agentId: 'researcher-2', role: 'academic-search' }),
      emit('AGENT_DISPATCHED', { agentId: 'researcher-3', role: 'patent-search' }),
      schedule('RESEARCH_TIMEOUT', { delay: '30m' }),
    ],
    
    AGENT_RESEARCH_COMPLETED: (event, state) => {
      if (state.researchResults.length >= 2) {
        return [emit('ANALYSIS_STARTED', {})]
      }
      return []
    },
    
    ANALYSIS_COMPLETED: () => [
      emit('HUMAN_REVIEW_REQUESTED', { reason: 'Analysis complete' }),
    ],
    
    'signal:HUMAN_REVIEW': (event) => {
      const p = event.payload as Record<string, unknown>
      if (p.decision === 'approved') {
        return [emit('REVIEW_APPROVED', { approvedBy: p.reviewer })]
      }
      return [emit('REVIEW_REJECTED', { rejectedBy: p.reviewer })]
    },
  },
})
```

## Running the Example

```bash
cd apps/examples/ai-agent-workflow
pnpm install
pnpm start
```
