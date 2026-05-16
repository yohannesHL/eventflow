export function makeIdempotencyKey(
  workflowId: string,
  eventId: string,
  reactorName: string,
): string {
  return `${workflowId}:${eventId}:${reactorName}`
}
