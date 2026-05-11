import { formatDate, severityColor } from '@/lib/format'
import { SeverityBadge } from './severity-badge'
import type { Alert } from '@/lib/api/types'

interface AlertItemProps {
  alert:  Alert
  compact?: boolean
}

export function AlertItem({ alert, compact = false }: AlertItemProps) {
  const ts         = alert.alert_timestamp ?? alert.created_at
  const accentColor = severityColor(alert.severity)

  if (compact) {
    return (
      <div
        className="flex items-center gap-3 py-2.5 border-b border-graphite-800 last:border-0 hover:bg-graphite-800/30 transition-colors px-1 rounded"
        style={{ borderLeft: `2px solid ${accentColor}`, paddingLeft: '8px' }}
      >
        <SeverityBadge severity={alert.severity} size="sm" />
        <div className="flex-1 min-w-0">
          <div className="text-sm text-graphite-200 truncate">
            District {alert.district} — {alert.event_count} events
          </div>
        </div>
        <div className="text-2xs font-mono text-graphite-500 shrink-0">
          {formatDate(ts)}
        </div>
      </div>
    )
  }

  return (
    <div
      className="rounded border border-graphite-700 bg-graphite-800 p-4 hover:border-graphite-600 transition-colors"
      style={{ borderLeft: `3px solid ${accentColor}` }}
    >
      <div className="flex items-start justify-between gap-4 mb-2">
        <div className="flex items-center gap-2">
          <SeverityBadge severity={alert.severity} size="md" />
          <span className="text-sm text-graphite-300 font-mono">District {alert.district}</span>
        </div>
        <time className="text-2xs font-mono text-graphite-500 shrink-0 mt-0.5">
          {formatDate(ts)}
        </time>
      </div>

      {alert.message && (
        <p className="text-sm text-graphite-300 mb-2">{alert.message}</p>
      )}

      <div className="flex flex-wrap gap-x-6 gap-y-1 text-2xs font-mono text-graphite-500">
        <span><span className="text-graphite-400">events:</span> {alert.event_count}</span>
        <span><span className="text-graphite-400">threshold:</span> {alert.threshold}</span>
        <span><span className="text-graphite-400">window:</span> {alert.window_seconds}s</span>
      </div>
    </div>
  )
}
