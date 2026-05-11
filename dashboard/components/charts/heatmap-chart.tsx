'use client'

import { useMemo } from 'react'

interface HeatCell {
  xLabel: string
  yLabel: string
  value:  number
}

interface HeatmapChartProps {
  data:     HeatCell[]
  xLabels:  string[]
  yLabels:  string[]
  height?:  number
}

function lerp(t: number): string {
  // 0 → dark teal, 1 → oxblood
  const r = Math.round(13  + t * (165 - 13))
  const g = Math.round(140 + t * (32  - 140))
  const b = Math.round(140 + t * (32  - 140))
  return `rgb(${r},${g},${b})`
}

export function HeatmapChart({ data, xLabels, yLabels, height = 280 }: HeatmapChartProps) {
  const max = useMemo(() => Math.max(...data.map((d) => d.value), 1), [data])

  if (!data.length) {
    return (
      <div
        className="flex items-center justify-center rounded border border-graphite-700 bg-graphite-800/50"
        style={{ height }}
      >
        <p className="text-sm text-graphite-500">No heatmap data</p>
      </div>
    )
  }

  const cellH = Math.max(24, Math.floor((height - 32) / yLabels.length))
  const cellW = `${(100 / xLabels.length).toFixed(2)}%`

  return (
    <div className="overflow-x-auto">
      <div style={{ minWidth: xLabels.length * 40 }}>
        {/* X-axis labels */}
        <div className="flex mb-1 ml-16">
          {xLabels.map((xl) => (
            <div
              key={xl}
              className="text-center text-2xs font-mono text-graphite-500 truncate"
              style={{ width: cellW }}
            >
              {xl}
            </div>
          ))}
        </div>

        {/* Rows */}
        {yLabels.map((yl) => (
          <div key={yl} className="flex items-center mb-px">
            <div className="w-16 pr-2 text-right text-2xs font-mono text-graphite-500 shrink-0 truncate">
              {yl}
            </div>
            <div className="flex flex-1">
              {xLabels.map((xl) => {
                const cell  = data.find((d) => d.xLabel === xl && d.yLabel === yl)
                const value = cell?.value ?? 0
                const t     = value / max
                return (
                  <div
                    key={xl}
                    className="relative group"
                    style={{ width: cellW, height: cellH }}
                  >
                    <div
                      className="absolute inset-px rounded-sm transition-opacity duration-100 group-hover:opacity-80"
                      style={{ background: lerp(t) }}
                    />
                    {/* Tooltip on hover */}
                    <div className="absolute bottom-full left-1/2 -translate-x-1/2 mb-1 hidden group-hover:flex z-10">
                      <div className="rounded bg-graphite-700 px-2 py-1 text-2xs font-mono text-graphite-200 whitespace-nowrap shadow">
                        {xl} {yl}: {value.toLocaleString()}
                      </div>
                    </div>
                  </div>
                )
              })}
            </div>
          </div>
        ))}
      </div>
    </div>
  )
}
