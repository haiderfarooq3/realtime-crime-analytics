import { NextResponse } from 'next/server'
import { query } from '@/lib/db/postgres'
import type { ViolenceSummary } from '@/lib/api/types'

export const dynamic = 'force-dynamic'

export async function GET() {
  try {
    const rows = await query<ViolenceSummary>(`
      SELECT dimension, month, district, community_area,
             homicide_count, nonfatal_count, gunshot_count,
             total_incidents, gunshot_proportion
      FROM violence_summary
      ORDER BY dimension, month, total_incidents DESC
    `)
    return NextResponse.json(rows)
  } catch (err) {
    console.error('[api/violence]', err)
    return NextResponse.json(
      { error: 'Unable to load violence data', status: 'no_data' },
      { status: 503 },
    )
  }
}
