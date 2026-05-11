'use client'

import {
  ResponsiveContainer,
  ScatterChart as RechartsScatter,
  Scatter,
  XAxis,
  YAxis,
  CartesianGrid,
  Tooltip,
  type TooltipProps,
} from 'recharts'
import { formatCount } from '@/lib/format'
import { colors } from '@/lib/theme'

export interface ScatterPoint {
  x:     number
  y:     number
  label: string
}

interface ScatterChartProps {
  data:       ScatterPoint[]
  xLabel?:    string
  yLabel?:    string
  pearsonR?:  number
  height?:    number
}

function CustomTooltip({ active, payload }: TooltipProps<number, string>) {
  if (!active || !payload?.length) return null
  const pt = payload[0]?.payload as ScatterPoint | undefined
  if (!pt) return null
  return (
    <div className="rounded border border-graphite-600 bg-graphite-800 px-3 py-2 shadow-panel text-sm">
      <div className="label-caps mb-1">{pt.label}</div>
      <div className="font-mono tnum text-graphite-200 text-xs space-y-0.5">
        <div>X: {formatCount(pt.x)}</div>
        <div>Y: {formatCount(pt.y)}</div>
      </div>
    </div>
  )
}

export function ScatterChart({
  data,
  xLabel  = 'X',
  yLabel  = 'Y',
  pearsonR,
  height  = 280,
}: ScatterChartProps) {
  if (!data.length) {
    return (
      <div
        className="flex items-center justify-center rounded border border-graphite-700 bg-graphite-800/50"
        style={{ height }}
      >
        <p className="text-sm text-graphite-500">No correlation data</p>
      </div>
    )
  }

  return (
    <div className="relative">
      {pearsonR !== undefined && (
        <div className="absolute top-2 right-4 z-10 text-right">
          <div className="label-caps mb-0.5">Pearson r</div>
          <div className="font-mono text-2xl tnum text-teal-300">
            {pearsonR.toFixed(3)}
          </div>
        </div>
      )}
      <ResponsiveContainer width="100%" height={height}>
        <RechartsScatter margin={{ top: 8, right: 80, left: 4, bottom: 20 }}>
          <CartesianGrid strokeDasharray="3 3" stroke={colors.borderDim} />
          <XAxis
            dataKey="x"
            type="number"
            name={xLabel}
            tickFormatter={formatCount}
            tick={{ fill: colors.textDim, fontSize: 11, fontFamily: 'var(--font-dm-mono)' }}
            axisLine={{ stroke: colors.border }}
            tickLine={false}
            label={{ value: xLabel, position: 'insideBottom', offset: -12, fill: colors.textDim, fontSize: 11 }}
          />
          <YAxis
            dataKey="y"
            type="number"
            name={yLabel}
            tickFormatter={formatCount}
            tick={{ fill: colors.textDim, fontSize: 11, fontFamily: 'var(--font-dm-mono)' }}
            axisLine={false}
            tickLine={false}
            width={48}
            label={{ value: yLabel, angle: -90, position: 'insideLeft', fill: colors.textDim, fontSize: 11 }}
          />
          <Tooltip content={<CustomTooltip />} />
          <Scatter
            data={data}
            fill="#1a8c8c"
            fillOpacity={0.7}
            stroke="#0f8080"
            strokeWidth={1}
          />
        </RechartsScatter>
      </ResponsiveContainer>
    </div>
  )
}
