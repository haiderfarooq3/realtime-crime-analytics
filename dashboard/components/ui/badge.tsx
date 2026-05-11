import { type HTMLAttributes } from 'react'
import { clsx } from 'clsx'

type BadgeVariant = 'critical' | 'high' | 'medium' | 'low' | 'neutral'

interface BadgeProps extends HTMLAttributes<HTMLSpanElement> {
  variant?: BadgeVariant
}

const variantClasses: Record<BadgeVariant, string> = {
  critical: 'bg-oxblood-900 text-oxblood-300 border-oxblood-700',
  high:     'bg-ember-900 text-ember-200 border-ember-700',
  medium:   'bg-amber-950 text-ember-300 border-ember-600',
  low:      'bg-teal-900 text-teal-200 border-teal-700',
  neutral:  'bg-graphite-700 text-graphite-300 border-graphite-600',
}

export function Badge({ variant = 'neutral', className, ...props }: BadgeProps) {
  return (
    <span
      className={clsx(
        'inline-flex items-center px-2 py-0.5 rounded-sm border',
        'text-2xs font-mono font-medium tracking-wider uppercase',
        variantClasses[variant],
        className,
      )}
      {...props}
    />
  )
}
