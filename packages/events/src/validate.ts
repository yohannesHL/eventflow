import type { EventSchemaRegistry } from './schema.js'

export function validateEventPayload(
  registry: EventSchemaRegistry,
  type: string,
  payload: unknown,
): unknown {
  const schema = registry.getSchema(type)
  return schema.parse(payload)
}
