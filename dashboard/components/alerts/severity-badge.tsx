import { clsx } from 'clsx'

type Severity = 'LOW' | 'MEDIUM' | 'HIGH' | 'CRITICAL'

interface SeverityBadgeProps {
  severity: Severity | string
  size?:    'sm' | 'md'
}

const config: Record<string, { cls: string; dot: string }> = {
  CRITICAL: {
    cls: 'border-oxblood-700 bg-oxblood-900/60 text-oxblood-300',
    dot: 'bg-oxblood-400',
  },
  HIGH: {
    cls: 'border-ember-700/60 bg-ember-900/40 text-ember-200',
    dot: 'bg-ember-400',
  },
  MEDIUM: {
    cls: 'border-ember-600/40 bg-amber-950/40 text-ember-300',
    dot: 'bg-ember-500',
  },
  LOW: {
    cls: 'border-teal-700/40 bg-teal-900/40 text-teal-200',
    dot: 'bg-teal-400',
  },
}

export function SeverityBadge({ severity, size = 'sm' }: SeverityBadgeProps) {
  const key = severity.toUpperCase()
  const { cls, dot } = config[key] ?? {
    cls: 'border-graphite-600 bg-graphite-800 text-graphite-400',
    dot: 'bg-graphite-500',
  }

  return (
    <span
      className={clsx(
        'inline-flex items-center gap-1.5 rounded-sm border font-mono font-medium uppercase tracking-wider',
        size === 'sm' ? 'text-2xs px-2 py-0.5' : 'text-xs px-2.5 py-1',
        cls,
      )}
    >
      <span className={clsx('w-1.5 h-1.5 rounded-full shrink-0', dot)} />
      {severity}
    </span>
  )
}
