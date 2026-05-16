const DURATION_REGEX = /^(\d+)(ms|s|m|h|d)$/

export function parseDuration(duration: string): number {
  const match = DURATION_REGEX.exec(duration)
  if (!match) throw new Error(`Invalid duration: ${duration}`)
  const value = parseInt(match[1]!, 10)
  const unit = match[2]
  switch (unit) {
    case 'ms': return value
    case 's': return value * 1000
    case 'm': return value * 60 * 1000
    case 'h': return value * 60 * 60 * 1000
    case 'd': return value * 24 * 60 * 60 * 1000
    default: throw new Error(`Unknown duration unit: ${unit}`)
  }
}
