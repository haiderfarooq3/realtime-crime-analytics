'use client'

import { useState } from 'react'
import useSWR from 'swr'
import { TrendChart }   from '@/components/charts/trend-chart'
import { BarChart }     from '@/components/charts/bar-chart'
import { HeatmapChart } from '@/components/charts/heatmap-chart'
import { Card, CardHeader, CardTitle, CardBody } from '@/components/ui/card'
import { Tabs, TabsList, TabsTrigger, TabsContent } from '@/components/ui/tabs'
import { ChartSkeleton } from '@/components/ui/skeleton'
import { fetchers } from '@/lib/api/fetchers'
import { isApiError } from '@/lib/api/types'
import { chartColors } from '@/lib/theme'

type Period = 'YEAR' | 'MONTH' | 'DAY_OF_WEEK' | 'HOUR'
type ChartType = 'line' | 'bar' | 'heatmap'

const HOURS = Array.from({ length: 24 }, (_, i) => String(i).padStart(2, '0'))
const DAYS  = ['Sunday','Monday','Tuesday','Wednesday','Thursday','Friday','Saturday']
const MONTHS = ['January','February','March','April','May','June','July','August','September','October','November','December']

export default function TrendsPage() {
  const [period, setPeriod]     = useState<Period>('YEAR')
  const [chartType, setChart]   = useState<ChartType>('line')

  const { data: rawData, isLoading } = useSWR(
    ['trends', period],
    () => fetchers.trends(period),
    { refreshInterval: 0, revalidateOnFocus: false },
  )

  const data = !rawData || isApiError(rawData) ? [] : rawData

  const barData = data.map((d) => ({
    label: d.label,
    value: d.count,
  }))

  // For heatmap: hour-of-day × day-of-week layout when period === 'HOUR'
  const heatCells = period === 'HOUR'
    ? HOURS.flatMap((h) =>
        DAYS.map((day) => ({
          xLabel: h,
          yLabel: day.slice(0, 3),
          value:  data.find((d) => d.label === h)?.count ?? 0,
        })),
      )
    : []

  return (
    <div className="max-w-[1200px] mx-auto">
      <div className="mb-6 animate-fade-up opacity-0" style={{ animationFillMode: 'forwards' }}>
        <h1 className="text-2xl font-semibold text-graphite-100 tracking-tight">Crime Trends</h1>
        <p className="text-sm text-graphite-500 mt-1">Aggregated from crime_trends table via Spark batch</p>
      </div>

      {/* Controls */}
      <div className="flex flex-wrap gap-4 mb-6 animate-fade-up opacity-0 stagger-2" style={{ animationFillMode: 'forwards' }}>
        <Tabs defaultValue="YEAR">
          <TabsList>
            {(['YEAR','MONTH','DAY_OF_WEEK','HOUR'] as Period[]).map((p) => (
              <TabsTrigger key={p} value={p} onClick={() => setPeriod(p)}>
                {p === 'DAY_OF_WEEK' ? 'Day' : p === 'HOUR' ? 'Hour' : p.charAt(0) + p.slice(1).toLowerCase()}
              </TabsTrigger>
            ))}
          </TabsList>
        </Tabs>

        <Tabs defaultValue="line">
          <TabsList>
            <TabsTrigger value="line" onClick={() => setChart('line')}>Area</TabsTrigger>
            <TabsTrigger value="bar"  onClick={() => setChart('bar')}>Bar</TabsTrigger>
            {period === 'HOUR' && (
              <TabsTrigger value="heatmap" onClick={() => setChart('heatmap')}>Heatmap</TabsTrigger>
            )}
          </TabsList>
        </Tabs>
      </div>

      {/* Chart */}
      <Card className="animate-fade-up opacity-0 stagger-3" style={{ animationFillMode: 'forwards' }}>
        <CardHeader>
          <CardTitle>
            Crime Count by {period === 'DAY_OF_WEEK' ? 'Day of Week' : period === 'HOUR' ? 'Hour of Day' : period.charAt(0) + period.slice(1).toLowerCase()}
          </CardTitle>
          <span className="text-2xs font-mono text-graphite-600">
            {data.length} data points
          </span>
        </CardHeader>
        <CardBody>
          {isLoading ? (
            <ChartSkeleton height={340} />
          ) : chartType === 'line' ? (
            <TrendChart data={data} height={340} color={chartColors.primary} />
          ) : chartType === 'bar' ? (
            <BarChart data={barData} height={340} color={chartColors.primary} />
          ) : (
            <HeatmapChart
              data={heatCells}
              xLabels={HOURS}
              yLabels={DAYS.map((d) => d.slice(0, 3))}
              height={300}
            />
          )}
        </CardBody>
      </Card>

      {/* Stats summary */}
      {!isLoading && data.length > 0 && (
        <div className="grid grid-cols-3 gap-4 mt-4 animate-fade-up opacity-0 stagger-4" style={{ animationFillMode: 'forwards' }}>
          {[
            { label: 'Total', value: data.reduce((s, d) => s + d.count, 0) },
            { label: 'Peak',  value: Math.max(...data.map((d) => d.count)) },
            { label: 'Avg',   value: Math.round(data.reduce((s,d) => s+d.count, 0) / data.length) },
          ].map(({ label, value }) => (
            <Card key={label} elevated>
              <CardBody className="py-3">
                <div className="label-caps mb-1">{label}</div>
                <div className="font-mono text-xl tnum text-graphite-100">
                  {value.toLocaleString('en-US')}
                </div>
              </CardBody>
            </Card>
          ))}
        </div>
      )}
    </div>
  )
}
