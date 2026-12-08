import { describe, it, expect } from 'vitest'
import { createInMemoryStore } from '../in-memory-store.js'

describe('InMemoryEventStore', () => {
  it('should append and load events', () => {
    const store = createInMemoryStore()
    store.append('wf-1', [{ type: 'A', payload: {} }])
    const events = store.load('wf-1')
    expect(events).toHaveLength(1)
    expect(events[0]!.type).toBe('A')
    expect(events[0]!.sequence).toBe(1)
  })

  it('should maintain per-workflow sequence', () => {
    const store = createInMemoryStore()
    store.append('wf-1', [{ type: 'A', payload: {} }])
    store.append('wf-2', [{ type: 'B', payload: {} }])
    store.append('wf-1', [{ type: 'C', payload: {} }])
    const wf1Events = store.load('wf-1')
    expect(wf1Events).toHaveLength(2)
    expect(wf1Events[0]!.sequence).toBe(1)
    expect(wf1Events[1]!.sequence).toBe(2)
    const wf2Events = store.load('wf-2')
    expect(wf2Events).toHaveLength(1)
    expect(wf2Events[0]!.sequence).toBe(1)
  })

  it('should filter by afterSequence', () => {
    const store = createInMemoryStore()
    store.append('wf-1', [{ type: 'A', payload: {} }, { type: 'B', payload: {} }, { type: 'C', payload: {} }])
    const events = store.load('wf-1', 2)
    expect(events).toHaveLength(1)
    expect(events[0]!.type).toBe('C')
  })

  it('should maintain global sequence', () => {
    const store = createInMemoryStore()
    store.append('wf-1', [{ type: 'A', payload: {} }])
    store.append('wf-2', [{ type: 'B', payload: {} }])
    const all = store.all()
    expect(all[0]!.globalSequence).toBe(1)
    expect(all[1]!.globalSequence).toBe(2)
  })

  it('clear() should reset everything', () => {
    const store = createInMemoryStore()
    store.append('wf-1', [{ type: 'A', payload: {} }])
    store.clear()
    expect(store.all()).toHaveLength(0)
    expect(store.load('wf-1')).toHaveLength(0)
  })
})
