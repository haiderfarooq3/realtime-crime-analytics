import { NextResponse } from 'next/server'
import { query } from '@/lib/db/postgres'
import type { Hotspot } from '@/lib/api/types'

export const dynamic = 'force-dynamic'

export async function GET() {
  try {
    const rows = await query<Hotspot>(`
      SELECT cluster_id, centroid_lat, centroid_lon, crime_count, radius_km, top_crime_type
      FROM hotspots
      ORDER BY crime_count DESC
    `)
    return NextResponse.json(rows)
  } catch (err) {
    console.error('[api/hotspots]', err)
    return NextResponse.json(
      { error: 'Unable to load hotspot data', status: 'no_data' },
      { status: 503 },
    )
  }
}
