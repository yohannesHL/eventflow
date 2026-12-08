export interface UpcasterDefinition {
  readonly eventType: string
  readonly fromVersion: number
  readonly toVersion: number
  readonly transform: (payload: Record<string, unknown>) => Record<string, unknown>
}

export interface UpcastableEvent {
  readonly type: string
  readonly version: number
  readonly payload: Record<string, unknown>
}

export interface UpcasterPipeline {
  upcast<T extends UpcastableEvent>(event: T): T
}

export function createUpcasterPipeline(
  upcasters: UpcasterDefinition[],
): UpcasterPipeline {
  const byType = new Map<string, UpcasterDefinition[]>()
  for (const u of upcasters) {
    const list = byType.get(u.eventType) ?? []
    list.push(u)
    byType.set(u.eventType, list)
  }
  for (const list of byType.values()) {
    list.sort((a, b) => a.fromVersion - b.fromVersion)
  }

  return {
    upcast<T extends UpcastableEvent>(event: T): T {
      const chain = byType.get(event.type)
      if (!chain || chain.length === 0) return event

      let version = event.version
      let payload = event.payload as Record<string, unknown>

      for (const u of chain) {
        if (u.fromVersion === version) {
          payload = u.transform(payload)
          version = u.toVersion
        }
      }

      if (version === event.version) return event
      return { ...event, version, payload } as T
    },
  }
}
