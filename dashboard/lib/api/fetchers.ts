/**
 * Typed client-side fetchers — used by SWR hooks.
 * All requests go through Next.js API routes; no direct DB access from client.
 */

import type {
  Alert,
  KpiData,
  TrendPoint,
  Hotspot,
  HotspotAssignment,
  ViolenceSummary,
  CorrelationRow,
  ArrestRate,
  OffenderDensity,
} from './types'

// Server-side (Server Components / route handlers) needs an absolute URL because
// Next.js production fetch doesn't resolve relative URLs without a request scope.
// Client-side, relative URLs work fine.
const BASE = typeof window === 'undefined'
  ? (process.env.NEXT_PUBLIC_API_BASE || 'http://localhost:3000')
  : ''

async function fetchJson<T>(url: string): Promise<T> {
  const res = await fetch(BASE + url, { next: { revalidate: 0 } })
  if (!res.ok) throw new Error(`HTTP ${res.status}: ${url}`)
  return res.json() as Promise<T>
}

export const fetchers = {
  kpis: () => fetchJson<KpiData>('/api/kpis'),

  alerts: (params?: { severity?: string; district?: string }) => {
    const qs = new URLSearchParams()
    if (params?.severity) qs.set('severity', params.severity)
    if (params?.district) qs.set('district', params.district)
    const query = qs.toString() ? `?${qs}` : ''
    return fetchJson<Alert[]>(`/api/alerts${query}`)
  },

  trends: (period: 'YEAR' | 'MONTH' | 'DAY_OF_WEEK' | 'HOUR') =>
    fetchJson<TrendPoint[]>(`/api/trends?period=${period}`),

  hotspots: () => fetchJson<Hotspot[]>('/api/hotspots'),

  hotspotAssignments: (clusterId: number) =>
    fetchJson<HotspotAssignment[]>(`/api/hotspots/${clusterId}/assignments`),

  violence: () => fetchJson<ViolenceSummary[]>('/api/violence'),

  correlations: (name: 'VIOLENCE_VS_ARREST' | 'OFFENDER_VS_CRIME') =>
    fetchJson<CorrelationRow[]>(`/api/correlations?name=${name}`),

  arrests: (dimension: 'TYPE' | 'DISTRICT' | 'RACE') =>
    fetchJson<ArrestRate[]>(`/api/arrests?dimension=${dimension}`),

  offenders: () => fetchJson<OffenderDensity[]>('/api/offenders'),

  health: () => fetchJson<{ postgres: boolean; mongo: boolean }>('/api/health'),
} as const
