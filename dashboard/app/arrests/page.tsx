'use client'

import { useState, useMemo } from 'react'
import useSWR from 'swr'
import { BarChart }  from '@/components/charts/bar-chart'
import { Card, CardHeader, CardTitle, CardBody } from '@/components/ui/card'
import { Tabs, TabsList, TabsTrigger } from '@/components/ui/tabs'
import { ChartSkeleton } from '@/components/ui/skeleton'
import { fetchers }   from '@/lib/api/fetchers'
import { isApiError } from '@/lib/api/types'
import { formatPct, formatCount } from '@/lib/format'
import { colors } from '@/lib/theme'

type Dimension = 'TYPE' | 'DISTRICT' | 'RACE'

export default function ArrestsPage() {
  const [dim, setDim] = useState<Dimension>('TYPE')

  const { data: rawData, isLoading } = useSWR(
    ['arrests', dim],
    () => fetchers.arrests(dim),
    { refreshInterval: 0, revalidateOnFocus: false },
  )

  const data = !rawData || isApiError(rawData) ? [] : rawData

  const chartData = useMemo(() =>
    data.slice(0, 10).map((d) => ({
      label: d.group_value,
      value: d.arrest_rate,
      color: d.arrest_rate > 0.5 ? colors.teal : d.arrest_rate > 0.3 ? colors.ember : colors.oxblood,
    })),
  [data])

  return (
    <div className="max-w-[1100px] mx-auto">
      <div className="mb-6 animate-fade-up opacity-0" style={{ animationFillMode: 'forwards' }}>
        <h1 className="text-2xl font-semibold text-graphite-100 tracking-tight">Arrest Rates</h1>
        <p className="text-sm text-graphite-500 mt-1">
          Arrest rate breakdown by crime type, district, and race
        </p>
      </div>

      {/* Dimension tabs */}
      <div className="mb-6 animate-fade-up opacity-0 stagger-2" style={{ animationFillMode: 'forwards' }}>
        <Tabs defaultValue="TYPE">
          <TabsList>
            <TabsTrigger value="TYPE"     onClick={() => setDim('TYPE')}>By Crime Type</TabsTrigger>
            <TabsTrigger value="DISTRICT" onClick={() => setDim('DISTRICT')}>By District</TabsTrigger>
            <TabsTrigger value="RACE"     onClick={() => setDim('RACE')}>By Race</TabsTrigger>
          </TabsList>
        </Tabs>
      </div>

      <div className="grid grid-cols-1 xl:grid-cols-3 gap-4">
        {/* Chart */}
        <div className="xl:col-span-2">
          <Card className="animate-fade-up opacity-0 stagger-3" style={{ animationFillMode: 'forwards' }}>
            <CardHeader>
              <CardTitle>
                Top 10 by Arrest Rate — {dim === 'TYPE' ? 'Crime Type' : dim === 'DISTRICT' ? 'District' : 'Race'}
              </CardTitle>
            </CardHeader>
            <CardBody>
              {isLoading ? <ChartSkeleton height={360} /> : (
                <BarChart
                  data={chartData}
                  height={360}
                  horizontal
                  valueFormat={(n) => formatPct(n)}
                />
              )}
            </CardBody>
          </Card>
        </div>

        {/* Data table */}
        <div className="xl:col-span-1">
          <Card className="animate-fade-up opacity-0 stagger-4 h-full" style={{ animationFillMode: 'forwards' }}>
            <CardHeader>
              <CardTitle>Full Table</CardTitle>
            </CardHeader>
            <CardBody className="p-0 overflow-y-auto max-h-[420px]">
              <table className="w-full text-xs">
                <thead className="sticky top-0 bg-graphite-800">
                  <tr className="border-b border-graphite-700">
                    {['Group', 'Crimes', 'Arrests', 'Rate'].map((h) => (
                      <th key={h} className="px-3 py-2 text-left label-caps text-graphite-500">{h}</th>
                    ))}
                  </tr>
                </thead>
                <tbody>
                  {isLoading ? (
                    Array.from({ length: 8 }).map((_, i) => (
                      <tr key={i}>
                        <td colSpan={4} className="px-3 py-2">
                          <div className="h-4 rounded bg-graphite-700 animate-pulse" />
                        </td>
                      </tr>
                    ))
                  ) : data.map((d, i) => (
                    <tr key={i} className="border-b border-graphite-800 hover:bg-graphite-750/40 transition-colors">
                      <td className="px-3 py-2 text-graphite-300 truncate max-w-[120px]">{d.group_value}</td>
                      <td className="px-3 py-2 font-mono tnum text-graphite-400">{formatCount(d.total_crimes)}</td>
                      <td className="px-3 py-2 font-mono tnum text-graphite-400">{formatCount(d.total_arrests)}</td>
                      <td className="px-3 py-2 font-mono tnum text-teal-300">{formatPct(d.arrest_rate)}</td>
                    </tr>
                  ))}
                </tbody>
              </table>
            </CardBody>
          </Card>
        </div>
      </div>
    </div>
  )
}
