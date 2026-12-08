# Observability

Monitor, debug, and troubleshoot EventFlow workflows.

## Timeline

View the complete event history for a workflow:

```ts
import { getTimeline } from '@eventflow/observability'

const timeline = await getTimeline(store, workflowId)

timeline.forEach(entry => {
  console.log(`${entry.timestamp}: ${entry.type}`)
  console.log(`  State: ${JSON.stringify(entry.state)}`)
  console.log(`  Effects: ${entry.effects.length}`)
})
```

Output:

```
2026-01-15T10:00:00Z: ORDER_PLACED
  State: { status: 'pending', orderId: 'ORD-123' }
  Effects: 2

2026-01-15T10:00:05Z: PAYMENT_RECEIVED
  State: { status: 'paid', orderId: 'ORD-123', paymentId: 'PAY-456' }
  Effects: 1

2026-01-15T10:05:00Z: ORDER_SHIPPED
  State: { status: 'shipped', trackingNumber: 'TRK-789' }
  Effects: 0
```

## Debug Dumps

Get a complete snapshot of workflow state:

```ts
import { debug } from '@eventflow/observability'

const dump = await debug(store, workflowId)

console.log(dump)
```

Output:

```json
{
  "workflowId": "wf-123",
  "workflowName": "order-workflow",
  "tenantId": "acme-corp",
  "status": "ready",
  "currentState": {
    "status": "shipped",
    "orderId": "ORD-123",
    "trackingNumber": "TRK-789"
  },
  "events": [
    { "sequenceNumber": 1, "type": "ORDER_PLACED", "timestamp": "..." },
    { "sequenceNumber": 2, "type": "PAYMENT_RECEIVED", "timestamp": "..." },
    { "sequenceNumber": 3, "type": "ORDER_SHIPPED", "timestamp": "..." }
  ],
  "pendingEffects": [],
  "locks": { "lockedUntil": null, "lockedBy": null }
}
```

## Dry Replay

Replay a workflow without side effects to debug state derivation:

```ts
import { dryReplay } from '@eventflow/observability'

const result = await dryReplay(store, workflowId, myWorkflow)

console.log('Final state:', result.state)
console.log('Effects produced:', result.effects)
console.log('Errors:', result.errors)
```

## Metrics

EventFlow exposes Prometheus-compatible metrics:

```ts
import { METRICS } from '@eventflow/observability'

METRICS.workflow_processed_duration.observe(duration)
METRICS.workflow_errors.inc()
METRICS.event_appended.inc({ workflowName: 'order-workflow' })
```

### Available Metrics

| Metric | Type | Description |
|--------|------|-------------|
| `eventflow_workflow_processed_duration` | Histogram | Time to process workflow |
| `eventflow_workflow_errors` | Counter | Failed workflow executions |
| `eventflow_event_appended` | Counter | Events appended by workflow |
| `eventflow_reactor_duration` | Histogram | Reactor execution time |
| `eventflow_projection_lag` | Gauge | Projection checkpoint lag |

## Logging

Use structured logging:

```ts
import { log } from '@eventflow/core'

const reactors = {
  ORDER_PLACED: (event, state) => [
    log('info', JSON.stringify({
      event: 'order_placed',
      orderId: state.orderId,
      total: state.total,
      timestamp: new Date().toISOString(),
    })),
  ],
}
```

## Distributed Tracing

EventFlow supports OpenTelemetry:

```ts
import { trace } from '@opentelemetry/api'

const span = trace.getTracer('eventflow').startSpan('process-workflow')
span.setAttribute('workflow.id', workflowId)
span.setAttribute('workflow.name', workflowName)

// ... process workflow ...

span.end()
```

## Best Practices

1. **Use timeline for debugging** — See full event history
2. **Export metrics** — Monitor with Prometheus/Grafana
3. **Log structured data** — JSON for machine parsing
4. **Trace across services** — Use correlation IDs
5. **Dry replay before deploying** — Verify state derivation
6. **Monitor projection lag** — Ensure projections stay up-to-date

## Next Steps

- [Deployment](/guide/deployment) — Production observability setup
