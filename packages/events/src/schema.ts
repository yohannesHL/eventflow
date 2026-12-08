import type { z } from 'zod'

export interface EventSchemaEntry {
  readonly version: number
  readonly schema: z.ZodType
}

export interface EventSchemaRegistry {
  readonly types: readonly string[]
  getSchema(type: string): z.ZodType
  getVersion(type: string): number
  has(type: string): boolean
}

export function defineEvents(
  definitions: Record<string, EventSchemaEntry>,
): EventSchemaRegistry {
  const entries = new Map(Object.entries(definitions))
  const types = Object.freeze([...entries.keys()])

  const registry: EventSchemaRegistry = {
    types,
    getSchema(type: string): z.ZodType {
      const entry = entries.get(type)
      if (!entry) throw new Error(`Unknown event type: ${type}`)
      return entry.schema
    },
    getVersion(type: string): number {
      const entry = entries.get(type)
      if (!entry) throw new Error(`Unknown event type: ${type}`)
      return entry.version
    },
    has(type: string): boolean {
      return entries.has(type)
    },
  }

  return Object.freeze(registry)
}
