export interface SnapshotConfig {
  /** Create a snapshot every N events. Default: 100 */
  snapshotEvery: number
}

const DEFAULT_CONFIG: SnapshotConfig = {
  snapshotEvery: 100,
}

export function shouldSnapshot(
  eventCount: number,
  lastSnapshotSeq: number,
  config: SnapshotConfig = DEFAULT_CONFIG,
): boolean {
  return eventCount - lastSnapshotSeq >= config.snapshotEvery
}
