import { KpiCard } from '@/components/kpi/kpi-card'
import { fetchers } from '@/lib/api/fetchers'
import { isApiError } from '@/lib/api/types'
import { formatPct } from '@/lib/format'
import {
  Database,
  UserCheck,
  Bell,
  AlertTriangle,
  MapPin,
  Activity,
} from 'lucide-react'

export async function OverviewKpis() {
  let data
  try {
    data = await fetchers.kpis()
  } catch {
    data = null
  }

  const isError = !data || isApiError(data)

  return (
    <>
      <KpiCard
        label="Total Crimes"
        value={isError ? null : data.total_crimes}
        subtext="all years"
        icon={<Database size={13} className="text-teal-400" />}
        accent="teal"
        animDelay={0}
      />
      <KpiCard
        label="Total Arrests"
        value={isError ? null : data.total_arrests}
        subtext="linked records"
        icon={<UserCheck size={13} className="text-teal-300" />}
        accent="teal"
        animDelay={40}
      />
      <KpiCard
        label="Arrest Rate"
        value={isError ? null : formatPct(data.arrest_rate)}
        subtext="crimes → arrests"
        icon={<Activity size={13} className="text-ember-300" />}
        accent="ember"
        animDelay={80}
      />
      <KpiCard
        label="Active Alerts"
        value={isError ? null : data.active_alerts}
        subtext="past 60 minutes"
        icon={<Bell size={13} className="text-oxblood-300" />}
        accent="oxblood"
        animDelay={120}
      />
      <KpiCard
        label="Top Crime Type"
        value={isError ? null : data.top_crime_type}
        icon={<AlertTriangle size={13} className="text-ember-300" />}
        accent="ember"
        animDelay={160}
      />
      <KpiCard
        label="Hottest District"
        value={isError ? null : (data.hottest_district === null ? '—' : `D-${data.hottest_district}`)}
        subtext="most alerts"
        icon={<MapPin size={13} className="text-oxblood-300" />}
        accent="oxblood"
        animDelay={200}
      />
    </>
  )
}
