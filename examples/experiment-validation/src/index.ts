/**
 * EventFlow Example: Experiment Validation Workflow
 *
 * Demonstrates:
 * - Workflow definition with typed state
 * - Event-driven state machine
 * - Reactors producing effects
 * - Signal-based human approval
 * - Scheduled timeouts
 */

import { experimentValidation } from './workflow.js'

console.log('=== EventFlow: Experiment Validation Workflow ===')
console.log()
console.log(`Workflow: ${experimentValidation.name} (v${experimentValidation.version})`)
console.log(`Initial state: ${JSON.stringify(experimentValidation.initialState, null, 2)}`)
console.log()
console.log('Registered reactors:')
for (const name of Object.keys(experimentValidation.reactors)) {
  console.log(`  - ${name}`)
}
console.log()
console.log('To run a full workflow, connect to PostgreSQL and use @eventflow/client.')
