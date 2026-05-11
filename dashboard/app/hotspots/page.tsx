import nextDynamic from 'next/dynamic'
import { Suspense } from 'react'
import type { Metadata } from 'next'
import { fetchers }    from '@/lib/api/fetchers'
import { isApiError }  from '@/lib/api/types'
import { Card, CardHeader, CardTitle, CardBody } from '@/components/ui/card'
import { Skeleton } from '@/components/ui/skeleton'
import { formatCount } from '@/lib/format'

export const metadata: Metadata = { title: 'Hotspot Map' }
// Skip prerender — Leaflet touches `window` and we always want fresh data
export const dynamic = 'force-dynamic'
export const revalidate = 0

// Dynamic import — NO SSR for Leaflet
const HotspotMap = nextDynamic(
  () => import('@/components/map/hotspot-map').then((m) => m.HotspotMap),
  {
    ssr: false,
    loading: () => (
      <Skeleton className="w-full h-[560px]" />
    ),
  },
)

export default async function HotspotsPage() {
  let hotspots = []
  try {
    const result = await fetchers.hotspots()
    if (!isApiError(result)) hotspots = result
  } catch {
    hotspots = []
  }

  return (
    <div className="max-w-[1400px] mx-auto">
      <div className="mb-6 animate-fade-up opacity-0" style={{ animationFillMode: 'forwards' }}>
        <h1 className="text-2xl font-semibold text-graphite-100 tracking-tight">Geospatial Hotspots</h1>
        <p className="text-sm text-graphite-500 mt-1">
          K-Means clustering (k=10) · click a centroid to inspect assigned crimes
        </p>
      </div>

      {/* Legend row */}
      <div className="flex flex-wrap gap-6 mb-4 text-xs font-mono text-graphite-500 animate-fade-up opacity-0 stagger-2" style={{ animationFillMode: 'forwards' }}>
        <span className="flex items-center gap-2">
          <span className="w-3 h-3 rounded-full bg-teal-400 opacity-75" />
          Low density
        </span>
        <span className="flex items-center gap-2">
          <span className="w-3 h-3 rounded-full bg-ember-400 opacity-75" />
          Medium
        </span>
        <span className="flex items-center gap-2">
          <span className="w-3 h-3 rounded-full bg-oxblood-400 opacity-75" />
          High density
        </span>
        <span className="text-graphite-600">{hotspots.length} clusters loaded</span>
      </div>

      {/* Map */}
      <Card className="mb-4 animate-fade-up opacity-0 stagger-3" style={{ animationFillMode: 'forwards' }}>
        <CardBody className="p-0">
          <Suspense fallback={<Skeleton className="w-full h-[560px]" />}>
            <HotspotMap hotspots={hotspots} />
          </Suspense>
        </CardBody>
      </Card>

      {/* Cluster table */}
      {hotspots.length > 0 && (
        <Card className="animate-fade-up opacity-0 stagger-4" style={{ animationFillMode: 'forwards' }}>
          <CardHeader>
            <CardTitle>Cluster Summary</CardTitle>
          </CardHeader>
          <CardBody className="p-0">
            <table className="w-full text-sm">
              <thead>
                <tr className="border-b border-graphite-700">
                  {['Cluster', 'Crimes', 'Top Type', 'Lat', 'Lon', 'Radius'].map((col) => (
                    <th key={col} className="px-4 py-2.5 text-left label-caps text-graphite-500">
                      {col}
                    </th>
                  ))}
                </tr>
              </thead>
              <tbody>
                {hotspots.map((h) => (
                  <tr key={h.cluster_id} className="border-b border-graphite-800 hover:bg-graphite-750/50 transition-colors">
                    <td className="px-4 py-2.5 font-mono text-graphite-300">C-{h.cluster_id}</td>
                    <td className="px-4 py-2.5 font-mono tnum text-teal-300">{formatCount(h.crime_count)}</td>
                    <td className="px-4 py-2.5 text-graphite-400 text-xs">{h.top_crime_type ?? '—'}</td>
                    <td className="px-4 py-2.5 font-mono text-graphite-500 text-xs tnum">{h.centroid_lat.toFixed(4)}</td>
                    <td className="px-4 py-2.5 font-mono text-graphite-500 text-xs tnum">{h.centroid_lon.toFixed(4)}</td>
                    <td className="px-4 py-2.5 font-mono text-graphite-500 text-xs tnum">{h.radius_km?.toFixed(2) ?? '—'} km</td>
                  </tr>
                ))}
              </tbody>
            </table>
          </CardBody>
        </Card>
      )}

      {hotspots.length === 0 && (
        <Card>
          <CardBody>
            <div className="flex flex-col items-center justify-center py-12 text-center">
              <p className="text-sm text-graphite-500">No hotspot data available</p>
              <p className="text-xs text-graphite-600 mt-1">Run the Spark K-Means batch job to populate hotspot data</p>
            </div>
          </CardBody>
        </Card>
      )}
    </div>
  )
}
