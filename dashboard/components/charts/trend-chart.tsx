'use client'

import {
  ResponsiveContainer,
  AreaChart,
  Area,
  XAxis,
  YAxis,
  CartesianGrid,
  Tooltip,
  type TooltipProps,
} from 'recharts'
import { formatCount } from '@/lib/format'
import { colors, chartColors } from '@/lib/theme'

interface TrendPoint {
  label:  string
  count:  number
}

interface TrendChartProps {
  data:    TrendPoint[]
  title?:  string
  height?: number
  color?:  string
}

function CustomTooltip({ active, payload, label }: TooltipProps<number, string>) {
  if (!active || !payload?.length) return null
  return (
    <div
      className="rounded border border-graphite-600 bg-graphite-800 px-3 py-2 shadow-panel text-sm"
    >
      <div className="label-caps mb-1">{label}</div>
      <div className="font-mono tnum text-teal-200 text-base">
        {formatCount(payload[0]?.value ?? 0)}
      </div>
    </div>
  )
}

export function TrendChart({
  data,
  height = 240,
  color  = chartColors.primary,
}: TrendChartProps) {
  if (!data.length) {
    return (
      <div
        className="flex items-center justify-center rounded border border-graphite-700 bg-graphite-800/50"
        style={{ height }}
      >
        <p className="text-sm text-graphite-500">No trend data available</p>
      </div>
    )
  }

  return (
    <ResponsiveContainer width="100%" height={height}>
      <AreaChart data={data} margin={{ top: 8, right: 4, left: 4, bottom: 0 }}>
        <defs>
          <linearGradient id="trendGrad" x1="0" y1="0" x2="0" y2="1">
            <stop offset="5%"  stopColor={color} stopOpacity={0.25} />
            <stop offset="95%" stopColor={color} stopOpacity={0}    />
          </linearGradient>
        </defs>
        <CartesianGrid
          strokeDasharray="3 3"
          stroke={colors.borderDim}
          vertical={false}
        />
        <XAxis
          dataKey="label"
          tick={{ fill: colors.textDim, fontSize: 11, fontFamily: 'var(--font-dm-mono)' }}
          axisLine={{ stroke: colors.border }}
          tickLine={false}
          dy={4}
        />
        <YAxis
          tickFormatter={formatCount}
          tick={{ fill: colors.textDim, fontSize: 11, fontFamily: 'var(--font-dm-mono)' }}
          axisLine={false}
          tickLine={false}
          width={48}
        />
        <Tooltip content={<CustomTooltip />} />
        <Area
          type="monotone"
          dataKey="count"
          stroke={color}
          strokeWidth={1.5}
          fill="url(#trendGrad)"
          dot={false}
          activeDot={{ r: 3, strokeWidth: 0, fill: color }}
        />
      </AreaChart>
    </ResponsiveContainer>
  )
}
