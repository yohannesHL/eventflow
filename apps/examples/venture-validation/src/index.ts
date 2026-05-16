/**
 * EventFlow Example: Venture Validation Workflow
 *
 * Demonstrates:
 * - Workflow definition with typed state
 * - Event-driven state machine
 * - Reactors producing effects
 * - Signal-based human approval
 * - Scheduled timeouts
 */

import { ventureValidation } from './workflow.js'

console.log('=== EventFlow: Venture Validation Workflow ===')
console.log()
console.log(`Workflow: ${ventureValidation.name} (v${ventureValidation.version})`)
console.log(`Initial state: ${JSON.stringify(ventureValidation.initialState, null, 2)}`)
console.log()
console.log('Registered reactors:')
for (const name of Object.keys(ventureValidation.reactors)) {
  console.log(`  - ${name}`)
}
console.log()
console.log('To run a full workflow, connect to PostgreSQL and use @eventflow/client.')
