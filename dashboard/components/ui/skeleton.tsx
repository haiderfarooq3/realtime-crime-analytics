import { type HTMLAttributes } from 'react'
import { clsx } from 'clsx'

interface SkeletonProps extends HTMLAttributes<HTMLDivElement> {
  lines?: number
}

export function Skeleton({ className, lines, ...props }: SkeletonProps) {
  if (lines && lines > 1) {
    return (
      <div className="space-y-2">
        {Array.from({ length: lines }).map((_, i) => (
          <div
            key={i}
            className={clsx(
              'h-4 rounded bg-graphite-700 animate-pulse',
              i === lines - 1 ? 'w-3/4' : 'w-full',
            )}
          />
        ))}
      </div>
    )
  }

  return (
    <div
      className={clsx(
        'rounded bg-graphite-700 animate-pulse',
        className,
      )}
      {...props}
    />
  )
}

export function KpiSkeleton() {
  return (
    <div className="rounded border border-graphite-700 bg-graphite-800 p-4 shadow-card">
      <Skeleton className="h-3 w-24 mb-3" />
      <Skeleton className="h-8 w-32 mb-2" />
      <Skeleton className="h-3 w-16" />
    </div>
  )
}

export function ChartSkeleton({ height = 240 }: { height?: number }) {
  return (
    <div
      className="w-full rounded bg-graphite-700 animate-pulse"
      style={{ height }}
    />
  )
}
