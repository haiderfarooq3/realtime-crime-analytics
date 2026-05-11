import { Suspense } from 'react'
import type { Metadata } from 'next'
import { OverviewKpis }    from './overview-kpis'
import { OverviewTrend }   from './overview-trend'
import { OverviewAlerts }  from './overview-alerts'
import { KpiSkeleton, ChartSkeleton, Skeleton } from '@/components/ui/skeleton'

export const metadata: Metadata = { title: 'Overview' }

export default function OverviewPage() {
  return (
    <div className="max-w-[1400px] mx-auto">
      {/* Page header */}
      <div className="mb-6 animate-fade-up" style={{ animationFillMode: 'forwards' }}>
        <h1 className="text-2xl font-semibold text-graphite-100 tracking-tight">
          Command Overview
        </h1>
        <p className="text-sm text-graphite-500 mt-1">
          Chicago crime analytics · all records 2001–present
        </p>
      </div>

      {/* KPI row */}
      <div className="grid grid-cols-2 md:grid-cols-3 xl:grid-cols-6 gap-4 mb-6">
        <Suspense fallback={<>{Array.from({ length: 6 }).map((_, i) => <KpiSkeleton key={i} />)}</>}>
          <OverviewKpis />
        </Suspense>
      </div>

      {/* Main content: trend + alert feed */}
      <div className="grid grid-cols-1 xl:grid-cols-3 gap-4">
        {/* Trend chart — spans 2 cols */}
        <div className="xl:col-span-2">
          <Suspense fallback={<ChartSkeleton height={320} />}>
            <OverviewTrend />
          </Suspense>
        </div>

        {/* Live alert feed */}
        <div className="xl:col-span-1">
          <Suspense fallback={<Skeleton className="h-80 w-full" />}>
            <OverviewAlerts />
          </Suspense>
        </div>
      </div>
    </div>
  )
}
