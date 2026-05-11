import { NextResponse, type NextRequest } from 'next/server'
import { query } from '@/lib/db/postgres'
import type { Alert } from '@/lib/api/types'

export const dynamic = 'force-dynamic'

export async function GET(req: NextRequest) {
  const { searchParams } = new URL(req.url)
  const severity = searchParams.get('severity')
  const district = searchParams.get('district')

  const conditions: string[] = []
  const params:     unknown[] = []

  if (severity) {
    params.push(severity.toUpperCase())
    conditions.push(`severity = $${params.length}`)
  }
  if (district) {
    params.push(Number(district))
    conditions.push(`district = $${params.length}`)
  }

  const where = conditions.length ? `WHERE ${conditions.join(' AND ')}` : ''

  try {
    const rows = await query<Alert>(`
      SELECT id, district, alert_timestamp, event_count, threshold,
             severity, window_seconds, message, created_at
      FROM alerts
      ${where}
      ORDER BY alert_timestamp DESC
      LIMIT 100
    `, params)

    return NextResponse.json(rows)
  } catch (err) {
    console.error('[api/alerts]', err)
    return NextResponse.json(
      { error: 'Unable to load alerts', status: 'no_data' },
      { status: 503 },
    )
  }
}
