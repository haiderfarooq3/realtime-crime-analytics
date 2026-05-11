'use client'

import { useState } from 'react'
import { LivePulse }    from '@/components/alerts/live-pulse'
import { AlertList }    from '@/components/alerts/alert-list'
import { Select }       from '@/components/ui/select'
import { useAlerts }    from '@/hooks/useAlerts'
import { isApiError }   from '@/lib/api/types'

const DISTRICTS = ['', '1','2','3','4','5','6','7','8','9','10','11','12','14','15','16','17','18','19','20','22','24','25']

export default function AlertsPage() {
  const [severity, setSeverity] = useState('')
  const [district, setDistrict] = useState('')

  const { data, isLoading, error } = useAlerts({
    severity: severity || undefined,
    district: district || undefined,
    interval: 5_000,
  })

  const alerts = Array.isArray(data) ? data : []
  const hasError = error || (data && isApiError(data))

  return (
    <div className="max-w-[900px] mx-auto">
      {/* Header */}
      <div className="flex items-start justify-between mb-6 gap-4 flex-wrap animate-fade-up opacity-0" style={{ animationFillMode: 'forwards' }}>
        <div>
          <h1 className="text-2xl font-semibold text-graphite-100 tracking-tight">
            Real-Time Alerts
          </h1>
          <p className="text-sm text-graphite-500 mt-1">
            Polling every 5 seconds · Storm anomaly detection
          </p>
        </div>
        <LivePulse label="Live feed" />
      </div>

      {/* Filters */}
      <div className="flex flex-wrap gap-3 mb-6 p-4 rounded border border-graphite-700 bg-graphite-800 animate-fade-up opacity-0 stagger-2" style={{ animationFillMode: 'forwards' }}>
        <Select
          label="Severity"
          value={severity}
          onChange={(e) => setSeverity(e.target.value)}
          className="w-36"
        >
          <option value="">All severities</option>
          <option value="CRITICAL">CRITICAL</option>
          <option value="HIGH">HIGH</option>
          <option value="MEDIUM">MEDIUM</option>
          <option value="LOW">LOW</option>
        </Select>

        <Select
          label="District"
          value={district}
          onChange={(e) => setDistrict(e.target.value)}
          className="w-36"
        >
          <option value="">All districts</option>
          {DISTRICTS.filter(Boolean).map((d) => (
            <option key={d} value={d}>District {d}</option>
          ))}
        </Select>

        <div className="flex items-end">
          <span className="text-sm text-graphite-500">
            {isLoading ? 'Refreshing…' : `${alerts.length} alert${alerts.length !== 1 ? 's' : ''}`}
          </span>
        </div>
      </div>

      {/* Alert list */}
      {hasError ? (
        <div className="rounded border border-graphite-700 bg-graphite-800 p-8 text-center">
          <p className="text-sm text-graphite-500">Unable to reach alert service</p>
          <p className="text-xs text-graphite-600 mt-1">Check Postgres connection and Storm topology</p>
        </div>
      ) : (
        <div className="space-y-3 animate-fade-up opacity-0 stagger-3" style={{ animationFillMode: 'forwards' }}>
          <AlertList alerts={alerts} isLoading={isLoading && !alerts.length} />
        </div>
      )}
    </div>
  )
}
