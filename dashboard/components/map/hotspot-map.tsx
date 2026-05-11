'use client'

import { useState, useEffect } from 'react'
import { MapContainer, TileLayer, CircleMarker, Popup, useMap } from 'react-leaflet'
import 'leaflet/dist/leaflet.css'
import type { Hotspot, HotspotAssignment } from '@/lib/api/types'
import { fetchers } from '@/lib/api/fetchers'
import { formatCount } from '@/lib/format'
import { colors } from '@/lib/theme'

const CHICAGO: [number, number] = [41.8781, -87.6298]

function lerpColor(t: number): string {
  // 0 (cold) → teal, 1 (hot) → oxblood
  const r = Math.round(26  + t * (165 - 26))
  const g = Math.round(140 + t * (32  - 140))
  const b = Math.round(140 + t * (32  - 140))
  return `rgb(${r},${g},${b})`
}

function ClusterMarker({
  hotspot,
  max,
  onSelect,
}: {
  hotspot:  Hotspot
  max:      number
  onSelect: (h: Hotspot) => void
}) {
  const t      = max > 0 ? hotspot.crime_count / max : 0
  const radius = 6 + t * 24  // 6–30px
  const fill   = lerpColor(t)

  return (
    <CircleMarker
      center={[hotspot.centroid_lat, hotspot.centroid_lon]}
      radius={radius}
      pathOptions={{
        fillColor:   fill,
        fillOpacity: 0.75,
        color:       fill,
        weight:      1,
        opacity:     0.6,
      }}
      eventHandlers={{ click: () => onSelect(hotspot) }}
    >
      <Popup>
        <div style={{ fontFamily: 'var(--font-dm-mono), monospace', color: colors.text, background: colors.bgElevated, padding: '8px', borderRadius: '4px', minWidth: '160px' }}>
          <div style={{ fontSize: '10px', letterSpacing: '0.1em', textTransform: 'uppercase', color: colors.textMuted, marginBottom: '4px' }}>
            Cluster {hotspot.cluster_id}
          </div>
          <div style={{ fontSize: '18px', fontWeight: 500, color: '#4db8b8' }}>
            {formatCount(hotspot.crime_count)}
          </div>
          <div style={{ fontSize: '11px', color: colors.textMuted, marginTop: '4px' }}>
            {hotspot.top_crime_type ?? 'Unknown type'}
          </div>
        </div>
      </Popup>
    </CircleMarker>
  )
}

// Force dark map pane background
function DarkPane() {
  const map = useMap()
  useEffect(() => {
    const pane = map.getPane('tilePane')
    if (pane) pane.style.filter = 'brightness(0.9) contrast(1.05)'
  }, [map])
  return null
}

interface HotspotMapProps {
  hotspots: Hotspot[]
}

export function HotspotMap({ hotspots }: HotspotMapProps) {
  const [selected,     setSelected]     = useState<Hotspot | null>(null)
  const [assignments,  setAssignments]  = useState<HotspotAssignment[]>([])
  const [loadingPanel, setLoadingPanel] = useState(false)

  const max = Math.max(...hotspots.map((h) => h.crime_count), 1)

  async function handleSelect(hotspot: Hotspot) {
    setSelected(hotspot)
    setLoadingPanel(true)
    try {
      const data = await fetchers.hotspotAssignments(hotspot.cluster_id)
      setAssignments(Array.isArray(data) ? data : [])
    } catch {
      setAssignments([])
    } finally {
      setLoadingPanel(false)
    }
  }

  if (hotspots.length === 0) {
    return (
      <div className="relative h-[560px] rounded border border-graphite-700 overflow-hidden">
        <MapContainer
          center={CHICAGO}
          zoom={11}
          style={{ height: '100%', width: '100%', background: '#0d0f12' }}
          zoomControl
        >
          <TileLayer
            url="https://{s}.basemaps.cartocdn.com/dark_all/{z}/{x}/{y}{r}.png"
            attribution='&copy; <a href="https://carto.com/">CARTO</a>'
            maxZoom={19}
          />
          <DarkPane />
        </MapContainer>
        {/* Empty state overlay — shown over the dark map */}
        <div className="absolute inset-0 flex items-center justify-center z-[1000] pointer-events-none">
          <div className="rounded border border-graphite-600 bg-graphite-900/90 backdrop-blur-sm px-6 py-5 text-center pointer-events-auto">
            <div className="w-10 h-10 rounded-full bg-graphite-800 border border-graphite-700 flex items-center justify-center mx-auto mb-3">
              <svg width="16" height="16" viewBox="0 0 24 24" fill="none" stroke="#5a6370" strokeWidth="1.5">
                <circle cx="12" cy="12" r="10" />
                <path d="M12 8v4M12 16h.01" />
              </svg>
            </div>
            <p className="text-sm text-graphite-300 font-medium">No cluster data loaded</p>
            <p className="text-xs text-graphite-500 mt-1 max-w-[220px]">
              Run the Spark K-Means batch job to generate hotspot centroids
            </p>
          </div>
        </div>
      </div>
    )
  }

  return (
    <div className="relative flex gap-4 h-[560px]">
      {/* Map */}
      <div className={`flex-1 rounded border border-graphite-700 overflow-hidden transition-all duration-200 ${selected ? 'xl:flex-[2]' : ''}`}>
        <MapContainer
          center={CHICAGO}
          zoom={11}
          style={{ height: '100%', width: '100%', background: '#0d0f12' }}
          zoomControl
        >
          <TileLayer
            url="https://{s}.basemaps.cartocdn.com/dark_all/{z}/{x}/{y}{r}.png"
            attribution='&copy; <a href="https://carto.com/">CARTO</a>'
            maxZoom={19}
          />
          <DarkPane />
          {hotspots.map((h) => (
            <ClusterMarker
              key={h.cluster_id}
              hotspot={h}
              max={max}
              onSelect={handleSelect}
            />
          ))}
        </MapContainer>
      </div>

      {/* Side panel */}
      {selected && (
        <div className="w-72 shrink-0 rounded border border-graphite-700 bg-graphite-800 flex flex-col overflow-hidden animate-slide-in">
          <div className="flex items-center justify-between p-4 border-b border-graphite-700">
            <div>
              <div className="label-caps mb-0.5">Cluster {selected.cluster_id}</div>
              <div className="font-mono text-xl tnum text-teal-300">
                {formatCount(selected.crime_count)} crimes
              </div>
            </div>
            <button
              onClick={() => { setSelected(null); setAssignments([]) }}
              className="w-6 h-6 rounded flex items-center justify-center text-graphite-500 hover:text-graphite-200 hover:bg-graphite-700 transition-colors"
            >
              ×
            </button>
          </div>

          <div className="p-4 border-b border-graphite-700">
            <div className="grid grid-cols-2 gap-3 text-sm">
              <div>
                <div className="label-caps mb-1">Top Type</div>
                <div className="text-graphite-200 text-xs">{selected.top_crime_type ?? '—'}</div>
              </div>
              <div>
                <div className="label-caps mb-1">Radius</div>
                <div className="font-mono text-graphite-200">{selected.radius_km?.toFixed(1) ?? '—'} km</div>
              </div>
            </div>
          </div>

          <div className="flex-1 overflow-y-auto p-4">
            <div className="label-caps mb-3">Sample Events</div>
            {loadingPanel ? (
              <div className="space-y-2">
                {Array.from({ length: 4 }).map((_, i) => (
                  <div key={i} className="h-8 rounded bg-graphite-700 animate-pulse" />
                ))}
              </div>
            ) : assignments.length === 0 ? (
              <p className="text-xs text-graphite-500">No assignment data available for this cluster</p>
            ) : (
              <div className="space-y-2">
                {assignments.slice(0, 20).map((a, i) => (
                  <div key={i} className="text-xs font-mono border-b border-graphite-700 pb-1.5">
                    <div className="text-graphite-300 truncate">{a.primary_type}</div>
                    <div className="text-graphite-500">{a.case_number}</div>
                  </div>
                ))}
              </div>
            )}
          </div>
        </div>
      )}
    </div>
  )
}
