'use client'

import {
  ResponsiveContainer,
  BarChart as RechartsBarChart,
  Bar,
  XAxis,
  YAxis,
  CartesianGrid,
  Tooltip,
  Cell,
  type TooltipProps,
} from 'recharts'
import { formatCount } from '@/lib/format'
import { colors, chartColors } from '@/lib/theme'

export interface BarDataPoint {
  label: string
  value: number
  color?: string
}

interface BarChartProps {
  data:        BarDataPoint[]
  height?:     number
  color?:      string
  horizontal?: boolean
  valueFormat?: (n: number) => string
}

function CustomTooltip({ active, payload, label }: TooltipProps<number, string>) {
  if (!active || !payload?.length) return null
  return (
    <div className="rounded border border-graphite-600 bg-graphite-800 px-3 py-2 shadow-panel text-sm">
      <div className="label-caps mb-1">{label}</div>
      <div className="font-mono tnum text-ember-200 text-base">
        {formatCount(payload[0]?.value ?? 0)}
      </div>
    </div>
  )
}

export function BarChart({
  data,
  height      = 240,
  color       = chartColors.secondary,
  horizontal  = false,
  valueFormat = formatCount,
}: BarChartProps) {
  if (!data.length) {
    return (
      <div
        className="flex items-center justify-center rounded border border-graphite-700 bg-graphite-800/50"
        style={{ height }}
      >
        <p className="text-sm text-graphite-500">No data to display</p>
      </div>
    )
  }

  const commonProps = {
    data,
    margin: horizontal
      ? { top: 4, right: 16, left: 4, bottom: 4 }
      : { top: 8, right: 4,  left: 4, bottom: 0 },
  }

  if (horizontal) {
    return (
      <ResponsiveContainer width="100%" height={height}>
        <RechartsBarChart {...commonProps} layout="vertical">
          <CartesianGrid strokeDasharray="3 3" stroke={colors.borderDim} horizontal={false} />
          <XAxis
            type="number"
            tickFormatter={valueFormat}
            tick={{ fill: colors.textDim, fontSize: 11, fontFamily: 'var(--font-dm-mono)' }}
            axisLine={{ stroke: colors.border }}
            tickLine={false}
          />
          <YAxis
            type="category"
            dataKey="label"
            width={120}
            tick={{ fill: colors.textMuted, fontSize: 11, fontFamily: 'var(--font-instrument)' }}
            axisLine={false}
            tickLine={false}
          />
          <Tooltip content={<CustomTooltip />} />
          <Bar dataKey="value" radius={[0, 2, 2, 0]} maxBarSize={18}>
            {data.map((entry, i) => (
              <Cell key={i} fill={entry.color ?? color} fillOpacity={0.85} />
            ))}
          </Bar>
        </RechartsBarChart>
      </ResponsiveContainer>
    )
  }

  return (
    <ResponsiveContainer width="100%" height={height}>
      <RechartsBarChart {...commonProps}>
        <CartesianGrid strokeDasharray="3 3" stroke={colors.borderDim} vertical={false} />
        <XAxis
          dataKey="label"
          tick={{ fill: colors.textDim, fontSize: 11, fontFamily: 'var(--font-dm-mono)' }}
          axisLine={{ stroke: colors.border }}
          tickLine={false}
          dy={4}
        />
        <YAxis
          tickFormatter={valueFormat}
          tick={{ fill: colors.textDim, fontSize: 11, fontFamily: 'var(--font-dm-mono)' }}
          axisLine={false}
          tickLine={false}
          width={48}
        />
        <Tooltip content={<CustomTooltip />} />
        <Bar dataKey="value" radius={[2, 2, 0, 0]} maxBarSize={36}>
          {data.map((entry, i) => (
            <Cell key={i} fill={entry.color ?? color} fillOpacity={0.85} />
          ))}
        </Bar>
      </RechartsBarChart>
    </ResponsiveContainer>
  )
}
