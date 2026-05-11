'use client'

import { useMemo } from 'react'
import useSWR from 'swr'
import { BarChart } from '@/components/charts/bar-chart'
import { Card, CardHeader, CardTitle, CardBody } from '@/components/ui/card'
import { ChartSkeleton } from '@/components/ui/skeleton'
import { fetchers }   from '@/lib/api/fetchers'
import { isApiError } from '@/lib/api/types'
import { formatCount } from '@/lib/format'
import { colors } from '@/lib/theme'

export default function OffendersPage() {
  const { data: rawData, isLoading } = useSWR(
    'offenders',
    fetchers.offenders,
    { refreshInterval: 0, revalidateOnFocus: false },
  )

  const data = !rawData || isApiError(rawData) ? [] : rawData

  const chartData = useMemo(() =>
    data.slice(0, 15).map((d) => ({
      label: d.district_name ?? `District ${d.district ?? '?'}`,
      value: d.total_offenders,
      color: d.minor_victim_count > 0 ? colors.oxblood : colors.teal,
    })),
  [data])

  const minorPriorityList = useMemo(() =>
    data.filter((d) => d.minor_victim_count > 0).sort((a, b) => b.minor_victim_count - a.minor_victim_count),
  [data])

  return (
    <div className="max-w-[1200px] mx-auto">
      <div className="mb-6 animate-fade-up opacity-0" style={{ animationFillMode: 'forwards' }}>
        <h1 className="text-2xl font-semibold text-graphite-100 tracking-tight">Sex Offender Density</h1>
        <p className="text-sm text-graphite-500 mt-1">
          Offender count by district · VICTIM_MINOR priority flagging
        </p>
      </div>

      {/* Summary row */}
      <div className="grid grid-cols-1 md:grid-cols-3 gap-4 mb-6">
        {[
          {
            label: 'Total Offenders',
            value: formatCount(data.reduce((s, d) => s + d.total_offenders, 0)),
            accent: 'text-graphite-100',
          },
          {
            label: 'Districts with VICTIM_MINOR',
            value: data.filter((d) => d.minor_victim_count > 0).length,
            accent: 'text-oxblood-300',
          },
          {
            label: 'Minor Victim Cases',
            value: formatCount(data.reduce((s, d) => s + d.minor_victim_count, 0)),
            accent: 'text-oxblood-300',
          },
        ].map(({ label, value, accent }, i) => (
          <Card
            key={label}
            className={`animate-fade-up opacity-0`}
            style={{ animationDelay: `${i * 50}ms`, animationFillMode: 'forwards' }}
          >
            <CardBody>
              <div className="label-caps mb-2">{label}</div>
              <div className={`font-mono text-3xl tnum ${accent}`}>{value}</div>
            </CardBody>
          </Card>
        ))}
      </div>

      <div className="grid grid-cols-1 xl:grid-cols-2 gap-4">
        {/* Density bar chart */}
        <Card className="animate-fade-up opacity-0 stagger-3" style={{ animationFillMode: 'forwards' }}>
          <CardHeader>
            <CardTitle>Offender Density by District</CardTitle>
            <div className="flex items-center gap-3 text-2xs font-mono text-graphite-500">
              <span className="flex items-center gap-1">
                <span className="w-2.5 h-2.5 rounded-full bg-teal-400" /> No minor cases
              </span>
              <span className="flex items-center gap-1">
                <span className="w-2.5 h-2.5 rounded-full bg-oxblood-400" /> Minor cases
              </span>
            </div>
          </CardHeader>
          <CardBody>
            {isLoading ? <ChartSkeleton height={340} /> : (
              <BarChart data={chartData} height={340} horizontal />
            )}
          </CardBody>
        </Card>

        {/* Priority list */}
        <Card className="animate-fade-up opacity-0 stagger-4" style={{ animationFillMode: 'forwards' }}>
          <CardHeader>
            <CardTitle>VICTIM_MINOR Priority Districts</CardTitle>
          </CardHeader>
          <CardBody className="p-0 overflow-y-auto max-h-[380px]">
            {isLoading ? (
              <div className="p-4 space-y-2">
                {Array.from({ length: 6 }).map((_, i) => (
                  <div key={i} className="h-12 rounded bg-graphite-700 animate-pulse" />
                ))}
              </div>
            ) : minorPriorityList.length === 0 ? (
              <div className="flex flex-col items-center justify-center py-12 text-center">
                <p className="text-sm text-graphite-500">No VICTIM_MINOR data</p>
                <p className="text-xs text-graphite-600 mt-1">Run Spark proximity analysis to populate</p>
              </div>
            ) : (
              <div>
                {minorPriorityList.map((d, i) => (
                  <div
                    key={i}
                    className="flex items-center gap-4 px-4 py-3 border-b border-graphite-800 hover:bg-graphite-750/30 transition-colors"
                  >
                    <div className="w-6 h-6 rounded-full bg-oxblood-900 border border-oxblood-700 flex items-center justify-center shrink-0">
                      <span className="text-2xs font-mono text-oxblood-300">{i + 1}</span>
                    </div>
                    <div className="flex-1 min-w-0">
                      <div className="text-sm text-graphite-200 truncate">
                        {d.district_name ?? `District ${d.district ?? '?'}`}
                      </div>
                      {d.station_address && (
                        <div className="text-2xs text-graphite-500 truncate">{d.station_address}</div>
                      )}
                    </div>
                    <div className="text-right shrink-0">
                      <div className="font-mono tnum text-oxblood-300 text-sm">
                        {d.minor_victim_count} minor
                      </div>
                      <div className="font-mono tnum text-graphite-500 text-2xs">
                        {formatCount(d.total_offenders)} total
                      </div>
                    </div>
                  </div>
                ))}
              </div>
            )}
          </CardBody>
        </Card>
      </div>

      {/* Full density table */}
      {!isLoading && data.length > 0 && (
        <Card className="mt-4 animate-fade-up opacity-0 stagger-5" style={{ animationFillMode: 'forwards' }}>
          <CardHeader>
            <CardTitle>Full Density Table</CardTitle>
          </CardHeader>
          <CardBody className="p-0">
            <div className="overflow-x-auto">
              <table className="w-full text-sm">
                <thead>
                  <tr className="border-b border-graphite-700">
                    {['District', 'Name', 'Total Offenders', 'Minor Victims', 'Station'].map((h) => (
                      <th key={h} className="px-4 py-2.5 text-left label-caps text-graphite-500">{h}</th>
                    ))}
                  </tr>
                </thead>
                <tbody>
                  {data.map((d, i) => (
                    <tr key={i} className="border-b border-graphite-800 hover:bg-graphite-750/30 transition-colors">
                      <td className="px-4 py-2.5 font-mono tnum text-graphite-400">{d.district ?? '—'}</td>
                      <td className="px-4 py-2.5 text-graphite-300">{d.district_name ?? '—'}</td>
                      <td className="px-4 py-2.5 font-mono tnum text-graphite-200">{formatCount(d.total_offenders)}</td>
                      <td className={`px-4 py-2.5 font-mono tnum ${d.minor_victim_count > 0 ? 'text-oxblood-300' : 'text-graphite-500'}`}>
                        {d.minor_victim_count}
                      </td>
                      <td className="px-4 py-2.5 text-graphite-500 text-xs">{d.station_address ?? '—'}</td>
                    </tr>
                  ))}
                </tbody>
              </table>
            </div>
          </CardBody>
        </Card>
      )}
    </div>
  )
}
