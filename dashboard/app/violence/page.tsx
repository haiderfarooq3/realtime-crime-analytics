'use client'

import { useMemo } from 'react'
import useSWR from 'swr'
import { BarChart }   from '@/components/charts/bar-chart'
import { TrendChart } from '@/components/charts/trend-chart'
import { Card, CardHeader, CardTitle, CardBody } from '@/components/ui/card'
import { ChartSkeleton } from '@/components/ui/skeleton'
import { fetchers }   from '@/lib/api/fetchers'
import { isApiError } from '@/lib/api/types'
import { formatCount, formatPct } from '@/lib/format'
import { colors } from '@/lib/theme'

export default function ViolencePage() {
  const { data: rawData, isLoading } = useSWR(
    'violence',
    fetchers.violence,
    { refreshInterval: 0, revalidateOnFocus: false },
  )

  const data = !rawData || isApiError(rawData) ? [] : rawData

  // Month-district split
  const monthData = useMemo(() => {
    const md = data.filter((d) => d.dimension === 'month_district' && !d.district)
    return md.map((d) => ({
      label: d.month ?? '',
      count: d.homicide_count + d.nonfatal_count,
    }))
  }, [data])

  // Gunshot proportion (first row with gunshot_proportion)
  const gunshotRow = useMemo(
    () => data.find((d) => d.dimension === 'gunshot_proportion'),
    [data],
  )

  // Top community areas
  const topCommunity = useMemo(() => {
    return data
      .filter((d) => d.dimension === 'top_community')
      .sort((a, b) => b.total_incidents - a.total_incidents)
      .slice(0, 10)
      .map((d) => ({
        label: `Area ${d.community_area ?? d.district ?? '?'}`,
        value: d.total_incidents,
        color: colors.oxblood,
      }))
  }, [data])

  return (
    <div className="max-w-[1200px] mx-auto">
      <div className="mb-6 animate-fade-up opacity-0" style={{ animationFillMode: 'forwards' }}>
        <h1 className="text-2xl font-semibold text-graphite-100 tracking-tight">Violence & Gunshot Analysis</h1>
        <p className="text-sm text-graphite-500 mt-1">
          Violence Reduction dataset · homicide vs non-fatal · gunshot injury rate
        </p>
      </div>

      {/* Gunshot gauge */}
      {gunshotRow && (
        <div className="grid grid-cols-1 md:grid-cols-3 gap-4 mb-6">
          {[
            { label: 'Total Incidents', value: formatCount(gunshotRow.total_incidents), accent: 'text-graphite-100' },
            { label: 'Homicides',       value: formatCount(gunshotRow.homicide_count),  accent: 'text-oxblood-300' },
            { label: 'Gunshot Rate',    value: formatPct(gunshotRow.gunshot_proportion ?? 0), accent: 'text-ember-300' },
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
      )}

      {/* Charts grid */}
      <div className="grid grid-cols-1 xl:grid-cols-2 gap-4">
        <Card className="animate-fade-up opacity-0 stagger-3" style={{ animationFillMode: 'forwards' }}>
          <CardHeader>
            <CardTitle>Violence by Month</CardTitle>
          </CardHeader>
          <CardBody>
            {isLoading ? <ChartSkeleton /> : (
              <TrendChart data={monthData} height={260} color="#a52020" />
            )}
          </CardBody>
        </Card>

        <Card className="animate-fade-up opacity-0 stagger-4" style={{ animationFillMode: 'forwards' }}>
          <CardHeader>
            <CardTitle>Top Community Areas by Incidents</CardTitle>
          </CardHeader>
          <CardBody>
            {isLoading ? <ChartSkeleton /> : (
              <BarChart data={topCommunity} height={260} horizontal />
            )}
          </CardBody>
        </Card>
      </div>

      {/* Homicide vs non-fatal table */}
      {!isLoading && data.filter((d) => d.dimension === 'month_district').length > 0 && (
        <Card className="mt-4 animate-fade-up opacity-0 stagger-5" style={{ animationFillMode: 'forwards' }}>
          <CardHeader>
            <CardTitle>Homicide vs Non-Fatal by Month</CardTitle>
          </CardHeader>
          <CardBody className="p-0">
            <div className="overflow-x-auto">
              <table className="w-full text-sm">
                <thead>
                  <tr className="border-b border-graphite-700">
                    {['Month','District','Homicides','Non-Fatal','Gunshots','Total'].map((h) => (
                      <th key={h} className="px-4 py-2.5 text-left label-caps text-graphite-500">{h}</th>
                    ))}
                  </tr>
                </thead>
                <tbody>
                  {data
                    .filter((d) => d.dimension === 'month_district')
                    .slice(0, 30)
                    .map((d, i) => (
                      <tr key={i} className="border-b border-graphite-800 hover:bg-graphite-750/40 transition-colors">
                        <td className="px-4 py-2.5 text-graphite-300">{d.month ?? '—'}</td>
                        <td className="px-4 py-2.5 font-mono text-graphite-400">{d.district ?? 'All'}</td>
                        <td className="px-4 py-2.5 font-mono tnum text-oxblood-300">{d.homicide_count}</td>
                        <td className="px-4 py-2.5 font-mono tnum text-graphite-300">{d.nonfatal_count}</td>
                        <td className="px-4 py-2.5 font-mono tnum text-ember-300">{d.gunshot_count}</td>
                        <td className="px-4 py-2.5 font-mono tnum text-graphite-200">{d.total_incidents}</td>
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
