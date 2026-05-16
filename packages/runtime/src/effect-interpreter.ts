import type { Effect } from '@eventflow/core'

export interface EffectHandlers {
  onEmit: (eventType: string, payload: unknown) => void | Promise<void>
  onSchedule: (eventType: string, delay: string, payload?: unknown) => void | Promise<void>
  onAction: (name: string, payload: unknown) => void | Promise<void>
  onPause: (reason: string) => void | Promise<void>
  onLog: (level: string, message: string) => void | Promise<void>
}

export async function interpretEffects(
  effects: Effect[],
  handlers: EffectHandlers,
): Promise<void> {
  for (const effect of effects) {
    switch (effect.type) {
      case 'emit':
        await handlers.onEmit(effect.eventType, effect.payload)
        break
      case 'schedule':
        await handlers.onSchedule(effect.eventType, effect.delay, effect.payload)
        break
      case 'action':
        await handlers.onAction(effect.name, effect.payload)
        break
      case 'signal.wait':
        await handlers.onPause(`signal:${effect.signalName}`)
        break
      case 'pause':
        await handlers.onPause(effect.reason)
        break
      case 'log':
        await handlers.onLog(effect.level, effect.message)
        break
      case 'retry':
        break
      case 'noop':
        break
    }
  }
}
