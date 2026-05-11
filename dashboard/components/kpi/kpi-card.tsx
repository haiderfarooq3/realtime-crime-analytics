import { type ReactNode } from 'react'
import { clsx } from 'clsx'
import { formatCount } from '@/lib/format'

type KpiAccent = 'teal' | 'ember' | 'oxblood' | 'neutral'

interface KpiCardProps {
  label:       string
  value:       string | number | null
  subtext?:    string
  icon?:       ReactNode
  accent?:     KpiAccent
  isLoading?:  boolean
  className?:  string
  animDelay?:  number
}

const accentMap: Record<KpiAccent, { border: string; iconBg: string; value: string }> = {
  teal:    { border: 'border-teal-700/40',    iconBg: 'bg-teal-900/50',    value: 'text-teal-200'    },
  ember:   { border: 'border-ember-700/40',   iconBg: 'bg-ember-900/50',   value: 'text-ember-200'   },
  oxblood: { border: 'border-oxblood-700/40', iconBg: 'bg-oxblood-900/50', value: 'text-oxblood-300' },
  neutral: { border: 'border-graphite-700',   iconBg: 'bg-graphite-700',   value: 'text-graphite-100'},
}

export function KpiCard({
  label,
  value,
  subtext,
  icon,
  accent = 'neutral',
  isLoading = false,
  className,
  animDelay = 0,
}: KpiCardProps) {
  const { border, iconBg, value: valueColor } = accentMap[accent]

  if (isLoading) {
    return (
      <div className={clsx(
        'rounded border bg-graphite-800 p-4 shadow-card animate-pulse',
        border,
        className,
      )}>
        <div className="h-3 w-24 rounded bg-graphite-700 mb-3" />
        <div className="h-8 w-32 rounded bg-graphite-700 mb-2" />
        <div className="h-3 w-16 rounded bg-graphite-700" />
      </div>
    )
  }

  const displayValue =
    value === null ? '—'
    : typeof value === 'number' ? formatCount(value)
    : value

  return (
    <div
      className={clsx(
        'rounded border bg-graphite-800 p-4 shadow-card',
        'animate-fade-up opacity-0',
        border,
        className,
      )}
      style={{ animationDelay: `${animDelay}ms`, animationFillMode: 'forwards' }}
    >
      <div className="flex items-start justify-between mb-3">
        <span className="label-caps">{label}</span>
        {icon && (
          <span className={clsx('w-7 h-7 rounded flex items-center justify-center', iconBg)}>
            {icon}
          </span>
        )}
      </div>

      <div className={clsx('font-mono text-3xl font-medium tnum leading-none mb-1', valueColor)}>
        {displayValue}
      </div>

      {subtext && (
        <div className="text-xs text-graphite-500 mt-1">{subtext}</div>
      )}
    </div>
  )
}
