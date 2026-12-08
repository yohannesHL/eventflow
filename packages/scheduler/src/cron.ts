export interface CronFields {
  minute: number[]
  hour: number[]
  dayOfMonth: number[]
  month: number[]
  dayOfWeek: number[]
}

function parseField(field: string, min: number, max: number): number[] {
  if (field === '*') return Array.from({ length: max - min + 1 }, (_, i) => min + i)
  if (field.includes('/')) {
    const [base, stepStr] = field.split('/')
    const step = parseInt(stepStr!, 10)
    const start = base === '*' ? min : parseInt(base!, 10)
    const values: number[] = []
    for (let i = start; i <= max; i += step) values.push(i)
    return values
  }
  if (field.includes(',')) return field.split(',').map((v) => parseInt(v, 10))
  return [parseInt(field, 10)]
}

export function parseCron(expression: string): CronFields {
  const parts = expression.trim().split(/\s+/)
  if (parts.length !== 5) throw new Error(`Invalid cron expression: "${expression}" (expected 5 fields)`)
  return {
    minute: parseField(parts[0]!, 0, 59),
    hour: parseField(parts[1]!, 0, 23),
    dayOfMonth: parseField(parts[2]!, 1, 31),
    month: parseField(parts[3]!, 1, 12),
    dayOfWeek: parseField(parts[4]!, 0, 6),
  }
}

export function getNextRun(expression: string, after: Date = new Date()): Date {
  const fields = parseCron(expression)
  const date = new Date(after.getTime() + 60_000)
  date.setSeconds(0, 0)
  const maxDate = new Date(after.getTime() + 365 * 24 * 60 * 60 * 1000)
  while (date < maxDate) {
    if (
      fields.minute.includes(date.getMinutes()) &&
      fields.hour.includes(date.getHours()) &&
      fields.dayOfMonth.includes(date.getDate()) &&
      fields.month.includes(date.getMonth() + 1) &&
      fields.dayOfWeek.includes(date.getDay())
    ) return date
    date.setTime(date.getTime() + 60_000)
  }
  throw new Error(`No valid run found within 1 year for cron: ${expression}`)
}
