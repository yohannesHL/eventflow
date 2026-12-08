/**
 * EventFlow Example: AI Agent Workflow
 *
 * Demonstrates multi-agent orchestration:
 * - Parallel agent dispatch
 * - Agent result aggregation
 * - Human-in-the-loop review
 * - Timeout handling
 */

import { aiAgentWorkflow } from './workflow.js'

console.log('=== EventFlow: AI Agent Research Workflow ===')
console.log()
console.log(`Workflow: ${aiAgentWorkflow.name} (v${aiAgentWorkflow.version})`)
console.log(`Initial state: ${JSON.stringify(aiAgentWorkflow.initialState, null, 2)}`)
console.log()
console.log('Agent orchestration pattern:')
console.log('  1. Task submitted → dispatch 3 research agents in parallel')
console.log('  2. Agents report findings → aggregate results')
console.log('  3. Analysis agent synthesizes research')
console.log('  4. Human reviews and approves/rejects')
console.log()
console.log('Registered reactors:')
for (const name of Object.keys(aiAgentWorkflow.reactors)) {
  console.log(`  - ${name}`)
}
