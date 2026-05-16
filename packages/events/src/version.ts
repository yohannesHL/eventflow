export function isNewerVersion(current: number, candidate: number): boolean {
  return candidate > current
}

export function assertVersionSequence(versions: number[]): void {
  for (let i = 1; i < versions.length; i++) {
    if (versions[i]! !== versions[i - 1]! + 1) {
      throw new Error(
        `Version gap: expected ${versions[i - 1]! + 1} but got ${versions[i]} at index ${i}`,
      )
    }
  }
}
