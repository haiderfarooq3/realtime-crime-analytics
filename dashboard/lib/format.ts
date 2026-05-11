/**
 * Number formatting helpers — all use Intl for locale-aware output.
 * Always produce tabular-numeral-friendly strings.
 */

export function formatCount(n: number): string {
  if (n >= 1_000_000) return `${(n / 1_000_000).toFixed(1)}M`
  if (n >= 1_000)    return `${(n / 1_000).toFixed(1)}k`
  return n.toLocaleString('en-US')
}

export function formatPct(n: number, decimals = 1): string {
  return `${(n * 100).toFixed(decimals)}%`
}

export function formatPearson(r: number): string {
  return r.toFixed(3)
}

export function formatDate(iso: string): string {
  return new Date(iso).toLocaleString('en-US', {
    month: 'short',
    day:   'numeric',
    hour:  '2-digit',
    minute:'2-digit',
  })
}

export function severityColor(sev: string): string {
  switch (sev.toUpperCase()) {
    case 'CRITICAL': return '#a52020'
    case 'HIGH':     return '#D97706'
    case 'MEDIUM':   return '#b45309'
    case 'LOW':      return '#1a8c8c'
    default:         return '#5a6370'
  }
}

export function severityBg(sev: string): string {
  switch (sev.toUpperCase()) {
    case 'CRITICAL': return 'rgba(139,26,26,0.15)'
    case 'HIGH':     return 'rgba(217,119,6,0.12)'
    case 'MEDIUM':   return 'rgba(180,83,9,0.12)'
    case 'LOW':      return 'rgba(26,140,140,0.1)'
    default:         return 'rgba(90,99,112,0.1)'
  }
}
