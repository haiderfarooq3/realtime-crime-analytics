'use client'

import { useState, useMemo } from 'react'
import useSWR from 'swr'
import { ScatterChart } from '@/components/charts/scatter-chart'
import { Card, CardHeader, CardTitle, CardBody } from '@/components/ui/card'
import { Tabs, TabsList, TabsTrigger, TabsContent } from '@/components/ui/tabs'
import { ChartSkeleton } from '@/components/ui/skeleton'
import { fetchers }   from '@/lib/api/fetchers'
import { isApiError } from '@/lib/api/types'
import type { CorrelationRow } from '@/lib/api/types'

type CorrName = 'VIOLENCE_VS_ARREST' | 'OFFENDER_VS_CRIME'

const LABELS: Record<CorrName, { title: string; xLabel: string; yLabel: string }> = {
  VIOLENCE_VS_ARREST: {
    title:  'Violence vs Arrest Rate by District',
    xLabel: 'Violence incidents',
    yLabel: 'Arrest rate',
  },
  OFFENDER_VS_CRIME: {
    title:  'Offender Density vs Crime Rate by Community Area',
    xLabel: 'Sex offender density',
    yLabel: 'Crime rate',
  },
}

function useCorrelations(name: CorrName) {
  return useSWR(
    ['correlations', name],
    () => fetchers.correlations(name),
    { refreshInterval: 0, revalidateOnFocus: false },
  )
}

function CorrView({ name }: { name: CorrName }) {
  const { data: rawData, isLoading } = useCorrelations(name)
  const data: CorrelationRow[] = !rawData || isApiError(rawData) ? [] : rawData
  const label = LABELS[name]

  const scatterData = useMemo(() =>
    data.map((d) => ({
      x:     d.metric_a_value,
      y:     d.metric_b_value,
      label: d.group_value,
    })),
  [data])

  const pearsonR = data[0]?.pearson_r ?? undefined

  return (
    <div className="space-y-4">
      {/* Pearson coefficient prominently */}
      {pearsonR !== undefined && (
        <div className="flex items-center gap-6 p-4 rounded border border-teal-700/30 bg-teal-900/10">
          <div>
            <div className="label-caps mb-1">Pearson Correlation Coefficient</div>
            <div className="font-mono text-4xl tnum text-teal-300">{pearsonR.toFixed(3)}</div>
          </div>
          <div className="text-xs text-graphite-500 max-w-xs">
            {Math.abs(pearsonR) > 0.7 ? 'Strong correlation — districts with more violence tend to have correspondingly higher/lower arrest rates.'
            : Math.abs(pearsonR) > 0.4 ? 'Moderate correlation — notable but not deterministic relationship.'
            : 'Weak correlation — these metrics vary independently across the dataset.'}
          </div>
        </div>
      )}

      <Card>
        <CardHeader>
          <CardTitle>{label.title}</CardTitle>
          <span className="text-2xs font-mono text-graphite-600">{data.length} data points</span>
        </CardHeader>
        <CardBody>
          {isLoading ? <ChartSkeleton height={300} /> : (
            <ScatterChart
              data={scatterData}
              xLabel={label.xLabel}
              yLabel={label.yLabel}
              height={320}
            />
          )}
        </CardBody>
      </Card>

      {/* Data table */}
      {data.length > 0 && (
        <Card>
          <CardHeader>
            <CardTitle>Raw Correlation Data</CardTitle>
          </CardHeader>
          <CardBody className="p-0">
            <div className="overflow-x-auto">
              <table className="w-full text-sm">
                <thead>
                  <tr className="border-b border-graphite-700">
                    {['Group', data[0]?.metric_a_name ?? 'Metric A', data[0]?.metric_b_name ?? 'Metric B'].map((h) => (
                      <th key={h} className="px-4 py-2.5 text-left label-caps text-graphite-500">{h}</th>
                    ))}
                  </tr>
                </thead>
                <tbody>
                  {data.slice(0, 25).map((d, i) => (
                    <tr key={i} className="border-b border-graphite-800 hover:bg-graphite-750/40">
                      <td className="px-4 py-2 text-graphite-300">{d.group_value}</td>
                      <td className="px-4 py-2 font-mono tnum text-teal-300">{d.metric_a_value.toFixed(2)}</td>
                      <td className="px-4 py-2 font-mono tnum text-ember-300">{d.metric_b_value.toFixed(2)}</td>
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

export default function CorrelationsPage() {
  const [active, setActive] = useState<CorrName>('VIOLENCE_VS_ARREST')

  return (
    <div className="max-w-[1100px] mx-auto">
      <div className="mb-6 animate-fade-up opacity-0" style={{ animationFillMode: 'forwards' }}>
        <h1 className="text-2xl font-semibold text-graphite-100 tracking-tight">Cross-Dataset Correlations</h1>
        <p className="text-sm text-graphite-500 mt-1">
          Pearson r computed by Spark · scatter plots showing cross-dataset relationships
        </p>
      </div>

      <div className="mb-6 animate-fade-up opacity-0 stagger-2" style={{ animationFillMode: 'forwards' }}>
        <Tabs defaultValue="VIOLENCE_VS_ARREST">
          <TabsList>
            <TabsTrigger value="VIOLENCE_VS_ARREST" onClick={() => setActive('VIOLENCE_VS_ARREST')}>
              Violence vs Arrest
            </TabsTrigger>
            <TabsTrigger value="OFFENDER_VS_CRIME" onClick={() => setActive('OFFENDER_VS_CRIME')}>
              Offender vs Crime
            </TabsTrigger>
          </TabsList>
        </Tabs>
      </div>

      <div className="animate-fade-up opacity-0 stagger-3" style={{ animationFillMode: 'forwards' }}>
        <CorrView key={active} name={active} />
      </div>
    </div>
  )
}
