import { NextResponse } from 'next/server'
import { query } from '@/lib/db/postgres'
import type { OffenderDensity } from '@/lib/api/types'

export const dynamic = 'force-dynamic'

export async function GET() {
  try {
    const rows = await query<OffenderDensity>(`
      SELECT district, total_offenders, minor_victim_count,
             "DISTRICT_NAME" AS district_name, station_address
      FROM sex_offender_density
      ORDER BY total_offenders DESC
    `)
    return NextResponse.json(rows)
  } catch (err) {
    console.error('[api/offenders]', err)
    return NextResponse.json(
      { error: 'Unable to load offender density data', status: 'no_data' },
      { status: 503 },
    )
  }
}
