'use client'

import { AlertItem } from './alert-item'
import { Skeleton } from '@/components/ui/skeleton'
import type { Alert } from '@/lib/api/types'

interface AlertListProps {
  alerts:     Alert[]
  isLoading?: boolean
  compact?:   boolean
}

export function AlertList({ alerts, isLoading = false, compact = false }: AlertListProps) {
  if (isLoading) {
    return (
      <div className="space-y-3">
        {Array.from({ length: 5 }).map((_, i) => (
          <Skeleton key={i} className="h-16 w-full" />
        ))}
      </div>
    )
  }

  if (!alerts.length) {
    return (
      <div className="flex flex-col items-center justify-center py-12 text-center">
        <div className="w-10 h-10 rounded-full bg-graphite-800 flex items-center justify-center mb-3">
          <svg width="16" height="16" viewBox="0 0 24 24" fill="none" stroke="#5a6370" strokeWidth="1.5">
            <path d="M22 12h-4l-3 9L9 3l-3 9H2" />
          </svg>
        </div>
        <p className="text-sm text-graphite-500">No alerts in this time window</p>
        <p className="text-xs text-graphite-600 mt-1">System is within normal thresholds</p>
      </div>
    )
  }

  return (
    <div className={compact ? '' : 'space-y-3'}>
      {alerts.map((alert) => (
        <AlertItem key={alert.id} alert={alert} compact={compact} />
      ))}
    </div>
  )
}
